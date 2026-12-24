//! A single backward sweep over all readers, followed by mask insertion.
//! Scalar expressions receive the union of requested result fields. The
//! diagnostic graph can separately enumerate every possible dependency.

use corgi::Shape;

use crate::ir::{Lambda, LinearOp};
use crate::lambda::Projection;
use crate::level::Level;
use crate::scope_ir::{self as st, Item, Node, Ref, Source};
use crate::shapes::{self, CollShape, ItemShapes, ScopeShapes};

#[derive(Clone, Debug)]
struct Site {
    shape: (Shape, Shape),
    diff: Shape,
    presence: usize,
    key: Vec<usize>,
    val: Vec<usize>,
}

impl Site {
    fn all(&self) -> Vec<usize> {
        std::iter::once(self.presence)
            .chain(self.key.iter().copied())
            .chain(self.val.iter().copied())
            .collect()
    }

    fn fields(&self, side: usize) -> &[usize] {
        if side == 0 {
            &self.key
        } else {
            &self.val
        }
    }

    fn request(&self, live: impl Fn(usize) -> bool) -> corgi::Demand {
        use corgi::Demand;
        let field = |&id: &usize| if live(id) { Demand::All } else { Demand::None };
        let part = |shape: &Shape, ids: &[usize]| match shape {
            Shape::Prod(_) => Demand::Prod(ids.iter().map(field).collect()),
            _ => ids.first().map(field).unwrap_or(Demand::None),
        };
        Demand::Prod(vec![part(&self.shape.0, &self.key), part(&self.shape.1, &self.val)])
    }
}

fn width(shape: &Shape) -> usize {
    match shape {
        Shape::Unit => 0,
        Shape::Prod(fields) => fields.len(),
        _ => 1,
    }
}

#[derive(Debug)]
enum PlannedItem {
    Op { output: Site, stages: Vec<Site> },
    Sub(Box<PlannedScope>),
}

#[derive(Debug)]
struct PlannedScope {
    imports: Vec<Site>,
    vars: Vec<Site>,
    items: Vec<PlannedItem>,
    exports: Vec<Site>,
}

impl PlannedScope {
    fn at(&self, r: &Ref) -> Result<&Site, String> {
        match r {
            Ref::Import(i) => self.imports.get(*i),
            Ref::Var(i) => self.vars.get(*i),
            Ref::Local(i) => match self.items.get(*i) {
                Some(PlannedItem::Op { output, .. }) => Some(output),
                _ => None,
            },
            Ref::ChildExport(i, e) => match self.items.get(*i) {
                Some(PlannedItem::Sub(scope)) => scope.exports.get(*e),
                _ => None,
            },
        }
        .ok_or_else(|| format!("projection: invalid reference {r:?}"))
    }
}

/// One row in `demand.ddp` is a field or a collection's presence. An edge
/// `(consumer, producer)` says that demanding the first fact demands the second.
#[derive(Clone, Debug)]
pub struct DemandGraph {
    pub seeds: Vec<usize>,
    pub edges: Vec<(usize, usize)>,
    pub facts: usize,
}

impl DemandGraph {
    /// The in-process mirror of `demand.ddp`.
    pub fn closure(&self) -> Vec<bool> {
        self.solve(&[])
    }

    fn solve(&self, calls: &[Call]) -> Vec<bool> {
        let mut next = vec![Vec::new(); self.facts];
        for &(from, to) in &self.edges { next[from].push(to); }
        let mut live = vec![false; self.facts];
        let mut queue = self.seeds.clone();
        // Each fact is expanded at most once, including across feedback.
        let spread = |queue: &mut Vec<usize>, live: &mut [bool], next: &[Vec<usize>]| {
            while let Some(id) = queue.pop() {
                if !live[id] {
                    live[id] = true;
                    queue.extend_from_slice(&next[id]);
                }
            }
        };
        spread(&mut queue, &mut live, &next);
        for call in calls.iter().rev() {
            let out = &call.output;
            if out.key.iter().chain(&out.val).any(|&id| live[id]) {
                queue.extend(call.inputs(&out.request(|id| live[id])));
            }
            // Only feedback can introduce a new request after a producer
            // has been visited. In that case keep all its arguments via a
            // single shared edge list, without revisiting the expression.
            let guard = next.len();
            for &id in out.key.iter().chain(&out.val) {
                if !live[id] { next[id].push(guard); }
            }
            next.push(call.slots.iter().flatten().copied().collect());
            live.push(false);
            spread(&mut queue, &mut live, &next);
        }
        live.truncate(self.facts);
        live
    }
}

struct Call {
    output: Site,
    lambda: Lambda,
    shapes: Vec<Shape>,
    slots: Vec<Vec<usize>>,
}

impl Call {
    fn inputs(&self, request: &corgi::Demand) -> impl Iterator<Item = usize> + '_ {
        graph_fields(&self.lambda, &self.shapes, request).into_iter()
            .filter_map(|(slot, field)| self.slots[slot].get(field).copied())
    }
}

#[derive(Default)]
struct Builder {
    graph: DemandGraph,
    calls: Vec<Call>,
}

impl Default for DemandGraph {
    fn default() -> Self {
        Self {
            seeds: Vec::new(),
            edges: Vec::new(),
            facts: 0,
        }
    }
}

impl Builder {
    fn fact(&mut self) -> usize {
        let id = self.graph.facts;
        self.graph.facts += 1;
        id
    }

    fn site(&mut self, key: Shape, val: Shape) -> Site {
        let presence = self.fact();
        let key_ids: Vec<_> = (0..width(&key)).map(|_| self.fact()).collect();
        let val_ids: Vec<_> = (0..width(&val)).map(|_| self.fact()).collect();
        // Presence factors out dependencies common to every output field.
        for &id in key_ids.iter().chain(&val_ids) { self.edge(id, presence); }
        Site {
            shape: (key, val),
            diff: Shape::Int,
            presence,
            key: key_ids,
            val: val_ids,
        }
    }

    fn shape_site(&mut self, shape: &CollShape) -> Site {
        Site { diff: shape.diff.clone(), ..self.site(shape.key.clone(), shape.val.clone()) }
    }

    fn edge(&mut self, from: usize, to: usize) {
        self.graph.edges.push((from, to));
    }

    fn require(&mut self, from: usize, site: &Site) {
        for to in site.all() {
            self.edge(from, to);
        }
    }

    fn presence(&mut self, from: &Site, input: &Site) {
        self.edge(from.presence, input.presence);
    }

    fn identity(&mut self, from: &Site, input: &Site) {
        self.presence(from, input);
        for side in 0..2 {
            let (out, src) = (from.fields(side), input.fields(side));
            if out.len() == src.len() {
                for (&o, &i) in out.iter().zip(src) {
                    self.edge(o, i);
                }
            } else {
                self.require(from.presence, input);
            }
        }
    }

    fn key_identity(&mut self, from: &Site, input: &Site) {
        self.presence(from, input);
        for (&out, &src) in from.key.iter().zip(&input.key) {
            self.edge(out, src);
        }
    }

    fn scale(&mut self, from: &Site, input: &Site) {
        self.key_identity(from, input);
        // The factor affects multiplicity even when the output value is unread.
        self.edge(from.presence, input.val[1]);
        for &id in &from.val { self.edge(id, input.val[0]); }
    }

    fn lift(&mut self, from: &Site, input: &Site) {
        self.key_identity(from, input);
        if let Some(&value) = from.val.first() {
            for &field in &input.val {
                self.edge(value, field);
            }
        }
    }

    fn opaque(&mut self, from: &Site, inputs: &[&Site]) {
        for input in inputs { self.require(from.presence, input); }
    }

    fn lambda(&mut self, from: &Site, inputs: &[&Site], lambda: &Lambda) {
        let shapes = input_shapes(inputs);
        let slots = (0..shapes.len()).map(|i| slot_fields(inputs, i).unwrap().to_vec()).collect();
        self.calls.push(Call { output: from.clone(), lambda: lambda.clone(), shapes, slots });
    }

    fn scalar_lambda(&mut self, from: &Site, inputs: &[&Site], lambda: &Lambda) {
        for (slot, field) in graph_fields(lambda, &input_shapes(inputs), &corgi::Demand::All) {
            if let Some(&id) = slot_fields(inputs, slot).and_then(|fields| fields.get(field)) {
                self.edge(from.presence, id);
            }
        }
    }

    fn half_join(
        &mut self,
        from: &Site,
        stream: &Site,
        arrangement: &Site,
        lambda: &Lambda,
    ) -> Result<(), String> {
        self.presence(from, stream);
        self.presence(from, arrangement);
        // Keys decide matching. The operator always consumes a lifted stream,
        // including its data time, even when the projection drops the time.
        let id = from.presence;
        for &key in stream.key.iter().chain(&arrangement.key) {
            self.edge(id, key);
        }
        self.edge(
            id,
            *stream
                .val
                .get(1)
                .ok_or("projection: half_join has no time field")?,
        );
        let Shape::Prod(stream_parts) = &stream.shape.1 else {
            return Err("projection: half_join stream value is not (value, time)".into());
        };
        let [stream_value, time] = stream_parts.as_slice() else {
            return Err("projection: half_join stream value is not (value, time)".into());
        };
        let shapes = vec![stream.shape.0.clone(), stream_value.clone(), arrangement.shape.1.clone(), time.clone()];
        let slots = vec![
            stream.key.clone(), vec![stream.val[0]; width(stream_value)],
            arrangement.val.clone(), vec![stream.val[1]; width(time)],
        ];
        self.calls.push(Call { output: from.clone(), lambda: lambda.on_half_join_columns(), shapes, slots });
        Ok(())
    }
}

fn slot_fields<'a>(inputs: &'a [&Site], slot: usize) -> Option<&'a [usize]> {
    match (inputs, slot) {
        ([site], 0) => Some(&site.key),
        ([site], 1) => Some(&site.val),
        ([left, _], 0) => Some(&left.key),
        ([left, _], 1) => Some(&left.val),
        ([_, right], 2) => Some(&right.val),
        _ => None,
    }
}

fn all_lambda_fields(shapes: &[Shape]) -> Vec<(usize, usize)> {
    shapes
        .iter()
        .enumerate()
        .flat_map(|(slot, shape)| (0..width(shape)).map(move |field| (slot, field)))
        .collect()
}

/// Keep all fields if Corgi cannot establish a narrower request.
fn graph_fields(lambda: &Lambda, shapes: &[Shape], demand: &corgi::Demand) -> Vec<(usize, usize)> {
    let all = || all_lambda_fields(shapes);
    let Ok(graph) = lambda.graph() else { return all() };
    let input_shape = Shape::Prod(shapes.to_vec());
    // Prove patterns at the original type before asking which input fields are read.
    let Ok(compiled) = corgi::compile(graph.as_ref().clone(), &input_shape) else {
        return all();
    };
    let Ok(analysis) = corgi::analyze_demand(compiled.graph(), &input_shape, demand) else {
        return all();
    };
    // Requests retain original field positions; projected_shape compacts them.
    // Inspect each original field separately so dropping an earlier field cannot
    // renumber the dependency edges used by DDIR's masks.
    fn field(demand: &corgi::Demand, index: usize) -> &corgi::Demand {
        match demand {
            corgi::Demand::Prod(fields) => &fields[index],
            other => other,
        }
    }
    let mut fields = Vec::new();
    for (slot, original) in shapes.iter().enumerate() {
        let demand = field(analysis.input_demand(), slot);
        let parts = match original { Shape::Prod(parts) => parts.as_slice(), other => std::slice::from_ref(other) };
        for (index, part) in parts.iter().enumerate() {
            let need = if matches!(original, Shape::Prod(_)) { field(demand, index) } else { demand };
            match need.projected_shape(part) {
                Ok(Shape::Unit) => {},
                Ok(_) => fields.push((slot, index)),
                Err(_) => return all(),
            }
        }
    }
    fields
}

fn input_shapes(inputs: &[&Site]) -> Vec<Shape> {
    match inputs {
        [site] => vec![site.shape.0.clone(), site.shape.1.clone()],
        [left, right] => vec![left.shape.0.clone(), left.shape.1.clone(), right.shape.1.clone()],
        _ => unreachable!("linear or join"),
    }
}

fn known(shape: &Option<CollShape>, where_: &str) -> Result<CollShape, String> {
    shape
        .clone()
        .ok_or_else(|| format!("projection: no shape for {where_}"))
}

fn build_scope(
    builder: &mut Builder,
    scope: &st::Scope,
    shapes: &ScopeShapes,
    parent: Option<&PlannedScope>,
    level: Level,
) -> Result<PlannedScope, String> {
    let imports = shapes
        .imports
        .iter()
        .enumerate()
        .map(|(i, shape)| {
            known(shape, &format!("import {i}")).map(|shape| builder.shape_site(&shape))
        })
        .collect::<Result<Vec<_>, _>>()?;
    let vars = shapes
        .vars
        .iter()
        .enumerate()
        .map(|(i, shape)| known(shape, &format!("var {i}")).map(|shape| builder.shape_site(&shape)))
        .collect::<Result<Vec<_>, _>>()?;
    let mut plan = PlannedScope {
        imports,
        vars,
        items: Vec::new(),
        exports: Vec::new(),
    };

    for (import, site) in scope.imports.iter().zip(&plan.imports) {
        if let Source::Parent(r) = &import.from {
            let source = parent
                .ok_or("projection: a root import names its parent")?
                .at(r)?;
            builder.identity(site, source);
            if import.shape.is_some() {
                builder.graph.seeds.extend(site.all());
            }
        }
    }
    for (var, site) in scope.vars.iter().zip(&plan.vars) {
        // A declaration constrains every feedback binding. Masking those fields would
        // violate that contract; an inferred shape does not impose the same demand.
        if var.shape.is_some() {
            builder.graph.seeds.extend(site.all());
        }
    }

    for (i, item) in scope.items.iter().enumerate() {
        match (item, &shapes.items[i]) {
            (Item::Op(node), ItemShapes::Op(shape)) => {
                let shape = known(shape, &format!("item {i}"))?;
                let output = builder.shape_site(&shape);
                let mut stages = Vec::new();
                match node {
                    Node::Linear { input, ops } => {
                        let mut before = plan.at(input)?.clone();
                        let steps = shapes::linear_shapes(
                            ops,
                            before.shape.0.clone(),
                            before.shape.1.clone(),
                            level,
                        )?;
                        if ops.is_empty() {
                            builder.identity(&output, &before);
                        }
                        for (j, op) in ops.iter().enumerate() {
                            let (key, val) = steps[j + 1].clone();
                            let after = if j + 1 == ops.len() {
                                output.clone()
                            } else {
                                builder.site(key, val)
                            };
                            match op {
                                LinearOp::Project(lambda) => {
                                    builder.presence(&after, &before);
                                    builder.lambda(&after, &[&before], lambda);
                                }
                                LinearOp::Filter(lambda) => {
                                    builder.identity(&after, &before);
                                    builder.scalar_lambda(&after, &[&before], lambda);
                                }
                                LinearOp::Negate => builder.identity(&after, &before),
                                LinearOp::Scale => builder.scale(&after, &before),
                                LinearOp::Lift => builder.lift(&after, &before),
                                LinearOp::FlatMap(lambda) => {
                                    builder.presence(&after, &before);
                                    // The lambda determines output presence as well as rows.
                                    builder.scalar_lambda(&after, &[&before], lambda);
                                }
                                LinearOp::JoinFunction(lambda) => {
                                    builder.presence(&after, &before);
                                    builder.scalar_lambda(&after, &[&before], lambda);
                                }
                            }
                            stages.push(after.clone());
                            before = after;
                        }
                    }
                    Node::Concat(refs) => {
                        for r in refs {
                            let input = plan.at(r)?;
                            builder.identity(&output, input);
                        }
                    }
                    Node::Arrange(r) => {
                        let input = plan.at(r)?;
                        builder.identity(&output, input);
                        for &key in &input.key { builder.edge(output.presence, key); }
                    }
                    Node::Join {
                        left,
                        right,
                        projection,
                    } => {
                        let (left, right) = (plan.at(left)?, plan.at(right)?);
                        builder.presence(&output, left);
                        builder.presence(&output, right);
                        for &key in left.key.iter().chain(&right.key) {
                            builder.edge(output.presence, key);
                        }
                        builder.lambda(&output, &[left, right], &projection.on_join_columns());
                    }
                    Node::HalfJoin {
                        stream,
                        arrangement,
                        projection,
                        ..
                    } => {
                        builder.half_join(
                            &output,
                            plan.at(stream)?,
                            plan.at(arrangement)?,
                            projection,
                        )?;
                    }
                    Node::Reduce { input, .. } => {
                        let input = plan.at(input)?;
                        builder.opaque(&output, &[input]);
                    }
                    Node::Inspect { input, .. } => {
                        // Inspection is observable even if its collection has
                        // no downstream consumer.
                        builder.graph.seeds.extend(output.all());
                        builder.opaque(&output, &[plan.at(input)?]);
                    }
                }
                plan.items.push(PlannedItem::Op { output, stages });
            }
            (Item::Sub(child), ItemShapes::Sub(child_shapes)) => {
                let child = build_scope(builder, child, child_shapes, Some(&plan), level.enter(child.kind))?;
                plan.items.push(PlannedItem::Sub(Box::new(child)));
            }
            _ => {
                return Err(format!(
                    "projection: item {i} disagrees with shape inference"
                ))
            }
        }
    }

    for bind in &scope.binds {
        let var = plan.vars[bind.var].clone();
        let source = plan.at(&bind.value)?.clone();
        builder.identity(&var, &source);
    }
    for (i, export) in scope.exports.iter().enumerate() {
        let shape = known(&shapes.exports[i], &format!("export {i}"))?;
        let site = builder.shape_site(&shape);
        let source = plan.at(&export.value)?.clone();
        builder.identity(&site, &source);
        if export.shape.is_some() {
            builder.graph.seeds.extend(site.all());
        }
        plan.exports.push(site);
    }
    Ok(plan)
}

fn mask_part(name: &str, shape: &Shape, facts: &[usize], live: &[bool]) -> String {
    match shape {
        Shape::Unit => "()".into(),
        Shape::Prod(fields) => {
            let values = fields
                .iter()
                .enumerate()
                .map(|(i, _)| {
                    if live[facts[i]] {
                        format!("{name}.{i}")
                    } else {
                        "()".into()
                    }
                })
                .collect::<Vec<_>>();
            format!("({})", values.join(", "))
        }
        _ => {
            if live[facts[0]] {
                name.into()
            } else {
                "()".into()
            }
        }
    }
}

fn mask_site_lambda(original: &Lambda, output: &Site, live: &[bool]) -> Option<Lambda> {
    if !needs_mask(&output.shape.0, &output.key, live) && !needs_mask(&output.shape.1, &output.val, live) {
        return None;
    }
    // Select live fields directly from the call result so corgi can eliminate dead work.
    Some(Lambda::compose("arg", &[(original, "arg".into())], |result| {
        let key = mask_part(&format!("{}.0", result[0]), &output.shape.0, &output.key, live);
        let val = mask_part(&format!("{}.1", result[0]), &output.shape.1, &output.val, live);
        format!("({key}, {val})")
    }))
}

fn needs_mask(shape: &Shape, facts: &[usize], live: &[bool]) -> bool {
    match shape {
        Shape::Unit => false,
        Shape::Prod(parts) => parts.iter().zip(facts).any(|(s, &id)| *s != Shape::Unit && !live[id]),
        _ => !live[facts[0]],
    }
}

fn rewrite_scope(scope: &mut st::Scope, plan: &PlannedScope, live: &[bool]) -> usize {
    let mut masked = 0;
    let labeled = scope.labels.len() == scope.items.len();
    let mut remap = Vec::with_capacity(scope.items.len());
    let mut items = Vec::with_capacity(scope.items.len());
    let mut labels = Vec::with_capacity(scope.labels.len());
    let identity = Lambda::new("input".into(), &corgi::Scope::default());
    for (i, (mut item, planned)) in std::mem::take(&mut scope.items)
        .into_iter()
        .zip(&plan.items)
        .enumerate()
    {
        match (&mut item, planned) {
            (Item::Op(Node::Linear { ops, .. }), PlannedItem::Op { stages, .. }) => {
                for (op, site) in ops.iter_mut().zip(stages) {
                    if let LinearOp::Project(lambda) = op {
                        if let Some(new) = mask_site_lambda(lambda, site, live) {
                            masked += site
                                .key
                                .iter()
                                .chain(&site.val)
                                .filter(|&&id| !live[id])
                                .count();
                            *lambda = new;
                        }
                    }
                }
            }
            (Item::Op(Node::Join { projection, .. } | Node::HalfJoin { projection, .. }), PlannedItem::Op { output, .. }) => {
                if let Some(new) = mask_site_lambda(projection, output, live) {
                    masked += output
                        .key
                        .iter()
                        .chain(&output.val)
                        .filter(|&&id| !live[id])
                        .count();
                    *projection = new;
                }
            }
            (Item::Op(Node::Reduce { input, reducer, .. }), PlannedItem::Op { output, .. }) => {
                if needs_mask(&output.shape.1, &output.val, live) {
                    let value = mask_part("input", &output.shape.1, &output.val, live);
                    let site = plan.at(input).expect("reduce input");
                    *reducer = reducer.project(&Projection::parse(&value).expect("a value mask"), &site.shape.0, &site.shape.1, &site.diff);
                    masked += output.val.iter().filter(|&&id| !live[id]).count();
                }
            }
            (Item::Sub(child), PlannedItem::Sub(plan)) => {
                masked += rewrite_scope(child, plan, live)
            }
            _ => {}
        }
        match &mut item {
            Item::Op(node) => match node {
                Node::Linear { input, .. }
                | Node::Arrange(input)
                | Node::Reduce { input, .. }
                | Node::Inspect { input, .. } => remap_ref(input, &remap),
                Node::Join { left, right, .. } => {
                    remap_ref(left, &remap);
                    remap_ref(right, &remap);
                }
                Node::HalfJoin {
                    stream,
                    arrangement,
                    ..
                } => {
                    remap_ref(stream, &remap);
                    remap_ref(arrangement, &remap);
                }
                Node::Concat(refs) => {
                    for r in refs.iter_mut() {
                        remap_ref(r, &remap);
                    }
                    if let PlannedItem::Op { output, .. } = planned {
                        if let Some(mut lambda) = mask_site_lambda(&identity, output, live) {
                            lambda.added_by = Some("projection pushdown");
                            let fields = output
                                .key
                                .iter()
                                .chain(&output.val)
                                .filter(|&&id| !live[id])
                                .count();
                            for r in refs.iter_mut() {
                                let project = Item::Op(Node::Linear {
                                    input: r.clone(),
                                    ops: vec![LinearOp::Project(lambda.clone())],
                                });
                                *r = Ref::Local(items.len());
                                items.push(project);
                                if labeled {
                                    labels.push(scope.labels[i].clone());
                                }
                                masked += fields;
                            }
                        }
                    }
                }
            },
            Item::Sub(child) => {
                for import in &mut child.imports {
                    if let Source::Parent(r) = &mut import.from {
                        remap_ref(r, &remap);
                    }
                }
            }
        }
        items.push(item);
        if labeled {
            labels.push(scope.labels[i].clone());
        }
        // Reduce keeps its grouping key. Readers already project it as needed;
        // concat arms receive their own mask when they need a common shape.
        remap.push(items.len() - 1);
    }
    for bind in &mut scope.binds {
        remap_ref(&mut bind.value, &remap);
    }
    for export in &mut scope.exports {
        remap_ref(&mut export.value, &remap);
    }
    for (_, value) in &mut scope.names {
        remap_ref(value, &remap);
    }
    scope.items = items;
    if labeled {
        scope.labels = labels;
    }
    masked
}

fn remap_ref(r: &mut Ref, remap: &[usize]) {
    match r {
        Ref::Local(i) | Ref::ChildExport(i, _) => {
            *i = remap[*i];
        }
        Ref::Import(_) | Ref::Var(_) => {}
    }
}

/// Build the backward demand graph for a typed program. `source` supplies any
/// root import shape absent from the program text, as for `shapes::infer`.
pub fn demand_graph(
    program: &st::Program,
    source: &dyn Fn(&Source) -> Option<st::RowShape>,
) -> Result<DemandGraph, String> {
    let (shapes, problems) = shapes::infer(program, source);
    if !problems.conflicts.is_empty() {
        return Err(problems.conflicts.join("; "));
    }
    if !problems.unknown.is_empty() {
        return Err(problems.unknown.join("; "));
    }
    let mut builder = Builder::default();
    let plan = build_scope(&mut builder, &program.root, &shapes, None, Level::root(program.root_width()))?;
    for export in &plan.exports {
        builder.graph.seeds.extend(export.all());
    }
    // Only diagnostics need every hypothetical output-to-input edge.
    for call in &builder.calls {
        for &output in call.output.key.iter().chain(&call.output.val) {
            let request = call.output.request(|id| id == output);
            builder.graph.edges.extend(call.inputs(&request).map(|id| (output, id)));
        }
    }
    Ok(builder.graph)
}

/// Run one projection sweep. The caller controls repetition and scheduling.
/// A rejected candidate leaves the original program intact.
pub fn pushdown(
    program: &mut st::Program,
    source: &dyn Fn(&Source) -> Option<st::RowShape>,
) -> Result<usize, String> {
    let (shapes, problems) = shapes::infer(program, source);
    if !problems.conflicts.is_empty() || !problems.unknown.is_empty() { return Ok(0); }
    let mut candidate = program.clone();
    let masked = sweep(&mut candidate, &shapes)?;
    if masked > 0 {
        let (checked, problems) = shapes::infer(&candidate, source);
        if !problems.conflicts.is_empty() || !problems.unknown.is_empty() || checked.exports != shapes.exports {
            return Ok(0);
        }
        *program = candidate;
    }
    Ok(masked)
}

pub(super) fn sweep(program: &mut st::Program, shapes: &ScopeShapes) -> Result<usize, String> {
    let mut builder = Builder::default();
    let plan = build_scope(&mut builder, &program.root, shapes, None, Level::root(program.root_width()))?;
    for export in &plan.exports { builder.graph.seeds.extend(export.all()); }
    let live = builder.graph.solve(&builder.calls);
    Ok(rewrite_scope(&mut program.root, &plan, &live))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{lower, parse};

    #[test]
    fn projection_only_visits_a_shared_producer_once() {
        let text = r#"let rows = input 0 : (int, (int, int, int));
            let shared = rows | map((k,v) -> (k,v));
            output "a" = shared | map((k, v) -> (k, v.0));
            output "b" = shared | map((k, v) -> (k, v.2));"#;
        let mut program = lower::lower_tree(parse::pipe::parse(text));
        let config = super::super::Config::parse("none,projection").unwrap();
        let runs = super::super::run(&mut program, &|_| None, &config,
            &crate::server::host_time(0), &mut |_, _, _| {});
        assert_eq!(runs.projection_rounds, 1);
        assert_eq!(runs.optimizer_rounds, 1);
        assert_eq!(runs.projection.changes, 1);
        let (checked, _) = shapes::infer(&program, &|_| None);
        let shared = checked.of(&Ref::Local(0)).unwrap();
        assert_eq!(shared.val, Shape::Prod(vec![Shape::Int, Shape::Unit, Shape::Int]));
    }

    #[test]
    fn projection_does_not_absorb_a_reduce_consumer() {
        let text = r#"let rows = input 0 : (int, (int, int));
            output "a" = rows | min | map((k, (x, y)) -> (k, x));"#;
        let mut program = lower::lower_tree(parse::pipe::parse(text));
        let before = program.op_count();
        assert_eq!(pushdown(&mut program, &|_| None).unwrap(), 1);
        assert_eq!(program.op_count(), before);
    }

    #[test]
    fn masking_leaves_the_reduction_in_place() {
        let text = r#"let rows = input 0 : (int, int);
            let dead = rows | map((k,v) -> ((k,v),v)) | distinct;
            output "out" = rows;"#;
        let mut program = lower::lower_tree(parse::pipe::parse(text));
        let exports = shapes::infer(&program, &|_| None).0.exports;
        assert!(pushdown(&mut program, &|_| None).unwrap() > 0);
        let once = format!("{program:?}");
        assert_eq!(pushdown(&mut program, &|_| None).unwrap(), 0);
        assert_eq!(once, format!("{program:?}"));
        assert_eq!(exports, shapes::infer(&program, &|_| None).0.exports);
    }

    #[test]
    fn declared_feedback_shapes_keep_their_fields() {
        let text = r#"let rows = input 0 : (int, int);
            s: { var x : (int, int); set x = rows | map((k,v) -> (k,v)); }
            let dead = rows | map((k,v) -> (v,k));
            output "out" = rows;"#;
        let mut program = lower::lower_tree(parse::pipe::parse(text));
        // The unrelated map can still be masked; violating the feedback declaration
        // would reject the whole candidate, including the unrelated field masks.
        assert!(pushdown(&mut program, &|_| None).unwrap() > 0);
        let (shapes, problems) = shapes::infer(&program, &|_| None);
        assert!(problems.conflicts.is_empty() && problems.unknown.is_empty());
        let ItemShapes::Sub(child) = &shapes.items[0] else { panic!("expected child") };
        let shape = child.vars[0].as_ref().unwrap();
        assert_eq!((&shape.key, &shape.val), (&Shape::Int, &Shape::Int));
    }

    #[test]
    fn graph_reads_selected_tuple_fields() {
        let lambda = Lambda::new(
            "let (row, ()) = input in ((row.0, (row.1, 1) add), ())".into(),
            &corgi::Scope::default(),
        );
        let shapes = [Shape::Prod(vec![Shape::Int, Shape::Int]), Shape::Unit];
        let mut builder = Builder::default();
        let out = builder.site(shapes[0].clone(), Shape::Unit);
        let request = |n| out.request(|id| id == n);
        assert_eq!(graph_fields(&lambda, &shapes, &request(out.key[0])), vec![(0, 0)]);
        assert_eq!(graph_fields(&lambda, &shapes, &request(out.key[1])), vec![(0, 1)]);
        assert!(graph_fields(&lambda, &shapes, &request(out.presence)).is_empty());
    }

    #[test]
    fn corgi_removes_work_feeding_a_masked_field() {
        let lambda = Lambda::new(
            "let (row, ()) = input in ((row.0, (row.1, 1) add), ())".into(),
            &corgi::Scope::default(),
        );
        let mut builder = Builder::default();
        let output = builder.site(Shape::Prod(vec![Shape::Int, Shape::Int]), Shape::Unit);
        let mut live = vec![false; builder.graph.facts];
        live[output.key[0]] = true;
        let masked = mask_site_lambda(&lambda, &output, &live).unwrap();
        let before = corgi::explain::explain(&corgi::optimize(&lambda.graph().unwrap()));
        let after = corgi::explain::explain(&corgi::optimize(&masked.graph().unwrap()));
        assert!(before.contains("BinImm(Add"));
        assert!(!after.contains("BinImm(Add"));
        // Reparse the serializable text, then check that its graph loses
        // exactly the same dead computation as the graph used immediately.
        let reparsed = Lambda::new(masked.src.clone(), &corgi::Scope::default());
        let reparsed_after = corgi::explain::explain(&corgi::optimize(reparsed.graph().unwrap()));
        assert!(!reparsed_after.contains("BinImm(Add"));
    }

    #[test]
    fn reduction_expressions_conservatively_keep_input_values() {
        let source = "let x = input 0 : (int, (int, int)) | map((k, v) -> (k, v));\n";
        let count = format!("{source}output \"out\" = x | count;\n");
        let distinct = format!("{source}output \"out\" = x | distinct;\n");
        let mut count = lower::lower_tree(parse::pipe::parse(&count));
        let mut distinct = lower::lower_tree(parse::pipe::parse(&distinct));
        // Count projects its values away as it is lowered, so the map's value goes unread.
        assert_eq!(pushdown(&mut count, &|_| None).unwrap(), 2);
        assert_eq!(pushdown(&mut distinct, &|_| None).unwrap(), 0);
    }

    #[test]
    fn an_unexported_inspect_still_reads_its_input() {
        let text = "let x = input 0 : (int, (int, int)) | map((k, v) -> (k, v));
                    let seen = x | inspect(seen);
                    output \"out\" = x | count;";
        let mut program = lower::lower_tree(parse::pipe::parse(text));
        assert_eq!(pushdown(&mut program, &|_| None).unwrap(), 0);
    }

    #[test]
    fn count_keeps_its_grouping_key() {
        let text = "let x = input 0 : ((int, int), ()) | map((k, v) -> (k, v));
                    output \"out\" = x | count | map(((a, _), n) -> ((a), n));";
        let mut program = lower::lower_tree(parse::pipe::parse(text));
        // Count still groups by both key fields. Its reader projects the key.
        assert_eq!(pushdown(&mut program, &|_| None).unwrap(), 0);
    }

    #[test]
    fn inserted_projections_keep_statement_labels() {
        let text = "let source = input 0 : ((int, int), ());
                    let left = source | map((row, ()) -> (row, ()));
                    let merged = source + left;
                    let counted = source | count;
                    output \"merged\" = merged | map((row, ()) -> (row.0, ()));
                    output \"counts\" = counted | map(((a, _), n) -> (a, n));";
        let mut program = lower::lower_tree(parse::pipe::parse(text));
        crate::passes::optimize(&mut program);
        assert_eq!(program.root.labels, [
            "merged", "counted", "counted", "output merged", "output counts",
        ]);
        assert!(pushdown(&mut program, &|_| None).unwrap() > 0);
        crate::passes::optimize(&mut program);
        // Both concat arms read the source after identity removal and share one
        // mask. It keeps the statement it serves; reduce keeps its grouping key.
        assert_eq!(program.root.labels.len(), program.root.items.len());
        assert_eq!(program.root.labels, [
            "merged", "merged", "counted", "counted",
            "output merged", "output counts",
        ]);
    }

    #[test]
    fn distinct_projects_only_after_deduplicating_full_rows() {
        use crate::server::Server;
        let text = "let x = input 0 : ((int, int), ())
                    | map((row, ()) -> (row, ()));
                    output \"out\" = x | distinct
                    | map((row, ()) -> (row.0, ())) | count;";
        let mut original = lower::lower_tree(parse::pipe::parse(text));
        crate::passes::optimize(&mut original);
        let mut projected = original.clone();
        assert_eq!(pushdown(&mut projected, &|_| None).unwrap(), 0);
        timely::execute_directly(move |worker| {
            let mut server = Server::new();
            server.install(worker, "before", &original).unwrap();
            server.install(worker, "after", &projected).unwrap();
            for name in ["before", "after"] {
                server.feed(name, &0.into(), "1,10", 0).unwrap();
                server.feed(name, &0.into(), "1,20", 0).unwrap();
                server.seal(name, &0.into(), &timely::progress::Antichain::new()).unwrap();
            }
            assert_eq!(
                server.snapshot(worker, "before::out").unwrap().rows(),
                server.snapshot(worker, "after::out").unwrap().rows()
            );
        });
    }

    #[test]
    fn concat_projects_both_arms_of_a_feedback_loop() {
        let text = "let source = input 0 : ((int, int), ());
                    let initial = source | map((row, ()) -> ((row.0, row.1), ()));
                    toy: {
                        set state = (initial) + (state | filter((row, ()) -> 0));
                    }
                    output \"out\" = toy::state | map((row, ()) -> ((row.0), ())) | count;";
        let mut program = lower::lower_tree(parse::pipe::parse(text));
        crate::passes::optimize(&mut program);
        assert!(pushdown(&mut program, &|_| None).unwrap() >= 2);
        let (_, check) = shapes::infer(&program, &|_| None);
        assert!(check.conflicts.is_empty(), "{:?}", check.conflicts);
        assert!(check.unknown.is_empty(), "{:?}", check.unknown);
    }

    #[test]
    fn flatmap_reads_only_the_list_it_explodes() {
        let text = "let x = input 0 : (int, (List(int), List(int)))
                    | map((k, v) -> (k, v));
                    output \"out\" = x | flatmap((k, v) -> (k, v.0) cap_list) | count;";
        let mut program = lower::lower_tree(parse::pipe::parse(text));
        assert_eq!(pushdown(&mut program, &|_| None).unwrap(), 1);
    }

    #[test]
    fn lift_does_not_read_an_unused_value() {
        let text = "let x = input 0 : (int, (int, int))
                    | map((k, v) -> (k, v));
                    output \"out\" = x | lift | map((k, (v, time)) -> (k, time));";
        let mut program = lower::lower_tree(parse::pipe::parse(text));
        assert_eq!(pushdown(&mut program, &|_| None).unwrap(), 2);
    }

    #[test]
    fn half_join_reads_keys_and_time_without_unused_payloads() {
        let text = "let a = input 0 : ((int, int), ())
                    | map(((k, x), ()) -> (k, x));
                    let b = input 1 : ((int, int, int), ())
                    | map(((k, y, z), ()) -> (k, (y, z)));
                    output \"out\" = a | lift
                    | half_join(b, 0, (k, ((x, yz), t)) -> (k, (x, t))) | count;";
        let mut program = lower::lower_tree(parse::pipe::parse(text));
        crate::passes::optimize(&mut program);
        // Count needs neither the payload nor the joined data time in the output.
        assert_eq!(pushdown(&mut program, &|_| None).unwrap(), 5);
        assert_eq!(pushdown(&mut program, &|_| None).unwrap(), 0);
        let (_, check) = shapes::infer(&program, &|_| None);
        assert!(check.conflicts.is_empty(), "{:?}", check.conflicts);
    }

    #[test]
    fn half_join_with_unit_payload_reaches_a_fixed_point() {
        let text = r#"let rows = input 0 : (int, ());
            output "out" = rows | lift
                | half_join(rows, 0, (k, (_, t)) -> (k, ((), t))) | count;"#;
        let mut program = lower::lower_tree(parse::pipe::parse(text));
        crate::passes::optimize(&mut program);
        // The unread time can be masked on the first pass. The unit payload must
        // not keep reporting changes until pushdown gives up and reverts the plan.
        assert!(pushdown(&mut program, &|_| None).unwrap() > 0);
        let once = format!("{program:?}");
        assert_eq!(pushdown(&mut program, &|_| None).unwrap(), 0);
        assert_eq!(format!("{program:?}"), once);
    }

    #[test]
    fn masked_half_join_matches_the_original_rows() {
        use crate::server::Server;
        let text = "let a = input 0 : ((int, int), ())
                    | map(((k, x), ()) -> (k, x));
                    let b = input 1 : ((int, int, int), ())
                    | map(((k, y, z), ()) -> (k, (y, z)));
                    output \"out\" = a | lift
                    | half_join(b, 0, (k, ((x, yz), t)) -> (k, (x, t))) | count;";
        let mut original = lower::lower_tree(parse::pipe::parse(text));
        crate::passes::optimize(&mut original);
        let mut projected = original.clone();
        assert_eq!(pushdown(&mut projected, &|_| None).unwrap(), 5);
        timely::execute_directly(move |worker| {
            let mut server = Server::new();
            server.install(worker, "before", &original).unwrap();
            server.install(worker, "after", &projected).unwrap();
            for name in ["before", "after"] {
                server.feed(name, &0.into(), "1,10", 0).unwrap();
                server.feed(name, &1.into(), "1,20,30", 0).unwrap();
                for input in [0, 1] { server.seal(name, &input.into(), &timely::progress::Antichain::new()).unwrap(); }
            }
            assert_eq!(
                server.snapshot(worker, "before::out").unwrap().rows(),
                server.snapshot(worker, "after::out").unwrap().rows()
            );
        });
    }
}
