//! Print the typed graph that the slot compiler runs. Source text is never an expression input.
//!
//! Patterns check shapes but carry no payload. After checking, we can omit them and name the
//! input fields the live graph reads. Immediate kernels expand to their ordinary binary forms.
//! A check reparses that text at the same shape, then compares compiled graphs or sampled rows.

use std::collections::{BTreeMap, BTreeSet};
use corgi::{ArithOp, BinOp, BitOp, Builder, CmpOp, Field, Graph, NodeRef, NumOp, Op, Pred, Red, Scalar, Shape, ShiftOp, TextOp, Heap, Handle};
use super::{Lambda, normalize::prepare};

type G = Graph<NumOp>;

pub(crate) struct Printed {
    pub text: String,
    pub fallback: bool,
    pub check: Check,
}

pub(crate) enum Check {
    Unchecked(String),
    Exact,
    Sampled,
    Failed(String),
}

/// Read the graph directly. Unknown input shapes prevent compilation and checking.
pub(crate) fn print(lambda: &Lambda, input: Option<&Shape>, check: bool) -> Printed {
    print_named(lambda, input, check, &[])
}

pub(crate) fn print_named(lambda: &Lambda, input: Option<&Shape>, check: bool, types: &[(String, Vec<(String, Shape)>)]) -> Printed {
    print_with(lambda, input, check, types, false, &Names::new())
}

/// Names for the parts of a lambda's input, by path.
pub(crate) type Names = BTreeMap<Vec<usize>, String>;

/// As `print`, with these names where the lambda reads just those parts.
pub(crate) fn print_reusing(lambda: &Lambda, input: &Shape, names: &Names) -> Printed {
    print_with(lambda, Some(input), false, &[], false, names)
}

/// The names that the pattern of a slot, `let pattern = input in body`, gives parts of its input.
pub(crate) fn pattern_names(src: &str) -> Names {
    let mut names = Names::new();
    let Some(rest) = src.strip_prefix("let ") else { return names };
    let Some((pattern, _)) = rest.split_once(" = input in ") else { return names };
    let (mut path, mut word, mut typed) = (vec![0], String::new(), None);
    let mut depth = 0;
    let mut finish = |at: &[usize], ended: &mut String| {
        let name = std::mem::take(ended);
        // The printer names what it computes `v0`, `v1` and so on.
        let taken = name == "input" || name.strip_prefix('v').is_some_and(|n| !n.is_empty() && n.bytes().all(|b| b.is_ascii_digit()));
        if !name.is_empty() && !name.starts_with('_') && !taken { names.insert(at[1..].to_vec(), name); }
    };
    for c in pattern.chars() {
        // A type after a name runs to the comma or parenthesis that ends the field.
        if let Some(at) = typed {
            match c {
                '(' => { depth += 1; continue }
                ')' if depth > at => { depth -= 1; continue }
                ',' | ')' if depth == at => typed = None,
                _ => continue,
            }
        }
        match c {
            '(' => { depth += 1; path.push(0); }
            ')' => { finish(&path, &mut word); depth -= 1; path.pop(); if path.is_empty() { return Names::new(); } }
            ',' => { finish(&path, &mut word); *path.last_mut().unwrap() += 1; }
            ':' => typed = Some(depth),
            c if c.is_ascii_alphanumeric() || c == '_' => word.push(c),
            c if c.is_whitespace() => {}
            _ => return Names::new(),
        }
    }
    if depth == 0 { finish(&path, &mut word); }
    names
}

/// Compositions bind the immediate input fields.
pub(crate) fn print_composed(lambda: &Lambda, input: &Shape) -> Printed {
    print_with(lambda, Some(input), false, &[], true, &Names::new())
}

fn print_with(lambda: &Lambda, input: Option<&Shape>, check: bool, types: &[(String, Vec<(String, Shape)>)], shallow: bool, reuse: &Names) -> Printed {
    let result = (|| {
        let original = lambda.graph()?;
        let Some(input) = input else {
            return Ok(Printed {
                text: format!("graph fallback (input shape unknown) {{\n{}\n}}", graph_text(original)),
                fallback: true, check: Check::Unchecked("input shape unknown".into()),
            });
        };
        corgi::shape_of(original, input)?;
        // Spell the canonical graph: each constant and unit counts rows from the input,
        // so nothing survives only as an anchor the surface syntax cannot write.
        let compiled = corgi::compile(original.as_ref().clone(), input)?.graph().clone();
        let graph = prepare(&compiled, input)?;
        let mut printer = Printer { types: types.to_vec(), shallow, reuse: reuse.clone(), ..Printer::default() };
        match printer.lambda(&graph, input) {
            Ok((pattern, body)) => {
                let declarations = printer.declarations.join(" ");
                let body = format!("{declarations}{body}");
                let text = format!("{pattern} -> {body}");
                let check = if check { check_text(&compiled, input, &text) }
                    else { Check::Unchecked("not requested".into()) };
                Ok(Printed { text, fallback: false, check })
            }
            Err(reason) => Ok(Printed {
                text: format!("graph fallback ({reason}) {{\n{}\n}}", graph_text(&compiled)),
                fallback: true, check: Check::Unchecked("no surface spelling".into()),
            }),
        }
    })();
    result.unwrap_or_else(|error: String| Printed {
        text: format!("graph unavailable ({error})"), fallback: true, check: Check::Failed(error),
    })
}

#[derive(Default)]
struct Printer {
    declarations: Vec<String>,
    types: Vec<(String, Vec<(String, Shape)>)>,
    shallow: bool,
    /// Names for the outermost input, taken when its pattern is written.
    reuse: Names,
}

impl Printer {
    fn shape(&mut self, shape: &Shape) -> Result<String, String> {
        Ok(match shape {
            Shape::Opaque(_) => return Err(format!("cannot print an unresolved type parameter {shape}")),
            Shape::Unit => "()".into(), Shape::Int => "int".into(), Shape::Float => "float".into(),
            Shape::Prod(fs) => tuple(fs.iter().map(|s| self.shape(s)).collect::<Result<Vec<_>, _>>()?),
            Shape::List(elem) => format!("List({})", self.shape(elem)?),
            Shape::Sum(lanes) => self.enum_name(&lanes.iter().cloned().map(Some).collect::<Vec<_>>())?,
        })
    }

    fn enum_name(&mut self, lanes: &[Option<Shape>]) -> Result<String, String> {
        if let Some((name, _)) = self.types.iter().find(|(_, variants)| {
            variants.len() == lanes.len() && variants.iter().zip(lanes).all(|((_, shape), lane)| lane.as_ref() == Some(shape))
        }) { return Ok(name.clone()); }
        let shapes = lanes.iter().map(|s| s.as_ref().map(|s| self.shape(s)).transpose()).collect::<Result<Vec<_>, _>>()?;
        let mut index = self.declarations.len();
        while self.types.iter().any(|(name, _)| *name == format!("S{index}"))
            || self.declarations.iter().any(|d| d.starts_with(&format!("enum S{index} = "))) { index += 1; }
        let name = format!("S{index}");
        let variants = shapes.iter().enumerate().map(|(i, s)| match s {
            Some(s) => format!("V{i} {s}"), None => format!("V{i}"),
        }).collect::<Vec<_>>().join(" | ");
        self.declarations.push(format!("enum {name} = {variants} in "));
        Ok(name)
    }

    fn lambda(&mut self, graph: &G, input: &Shape) -> Result<(String, String), String> {
        let max_depth = if graph.node_count() > 4096 { 512 } else { 2048 };
        let nodes: Vec<_> = graph.nodes().collect();
        let shapes = corgi::node_shapes(graph, input)?;
        let mut paths: Vec<Option<Vec<usize>>> = Vec::new();
        let mut uses = vec![0usize; nodes.len()];
        let mut read = BTreeSet::new();
        for node in &nodes {
            let path = match node {
                NodeRef::Input => Some(Vec::new()),
                NodeRef::Tuple(fields) => {
                    for &i in *fields { uses[i] += 1; if let Some(p) = &paths[i] { read.insert(p.clone()); } }
                    None
                }
                NodeRef::Op(op, i) => {
                    uses[*i] += 1;
                    let path = if let NumOp::Core(Op::Field(f)) = op {
                        paths[*i].as_ref().map(|p| { let mut p = p.clone(); p.push(*f); p })
                    } else { None };
                    if path.is_none() && !matches!(op, NumOp::Core(Op::Lit(_) | Op::Unit)) {
                        if let Some(p) = &paths[*i] { read.insert(p.clone()); }
                    }
                    path
                }
            };
            paths.push(path);
        }
        uses[graph.output()] += 1;
        if let Some(p) = &paths[graph.output()] { read.insert(p.clone()); }
        if self.shallow { read = read.into_iter().map(|p| p.into_iter().take(1).collect()).collect(); }
        // A fused `GatherRange` reads a pair `((lo, hi), haystack)` that only it reads. Spelling the
        // pair as `((lo, hi) range, haystack)` and the op as `gather` writes the unfused form, which
        // corgi fuses again, and evaluates neither part twice.
        let ranged: BTreeSet<usize> = nodes.iter().filter_map(|node| match node {
            NodeRef::Op(NumOp::Core(Op::GatherRange), i) if uses[*i] == 1
                && matches!(nodes[*i], NodeRef::Tuple(fields) if fields.len() == 2) => Some(*i),
            _ => None,
        }).collect();
        if let Some(index) = nodes.iter().enumerate().find_map(|(index, node)| {
            matches!(node, NodeRef::Op(NumOp::Core(Op::GatherRange), i) if !ranged.contains(i)).then_some(index)
        }) {
            return Err(format!("gather_range at node {index} reads a pair it does not own"));
        }
        let mut names = BTreeMap::new();
        let pattern = pattern(input, &mut Vec::new(), &read, &std::mem::take(&mut self.reuse), &mut names);
        let mut expressions: Vec<String> = Vec::new();
        let mut depths = Vec::new();
        let mut remaining = uses.clone();
        let mut bindings = String::new();
        let mut next = 0;
        for (index, node) in nodes.iter().enumerate() {
            let mut expression = if let Some(path) = &paths[index] {
                path_name(path, &names).unwrap_or_else(|| "input".into())
            } else {
                match node {
                    NodeRef::Input => unreachable!(),
                    NodeRef::Tuple(fields) if ranged.contains(&index) => tuple(vec![format!("{} range", expressions[fields[0]]), expressions[fields[1]].clone()]),
                    NodeRef::Tuple(fields) => tuple(fields.iter().map(|&i| expressions[i].clone()).collect()),
                    NodeRef::Op(NumOp::Core(Op::Unwrap), i) if uses[*i] == 1 && matches!(nodes[*i], NodeRef::Op(NumOp::Core(Op::MapSum(_)), _)) => {
                        let NodeRef::Op(NumOp::Core(Op::MapSum(arms)), arg) = &nodes[*i] else { unreachable!() };
                        let Shape::Sum(lanes) = &shapes[*arg] else { unreachable!() };
                        let arms = arms.iter().map(|(tag, body)| {
                            let (p, b) = self.lambda(body, &lanes[*tag])?;
                            Ok(format!("{tag} ({p} -> {b})"))
                        }).collect::<Result<Vec<_>, String>>()?;
                        format!("{} match ({})", expressions[*arg], arms.join(", "))
                    }
                    NodeRef::Op(NumOp::Core(Op::Gather), i) if self.shallow && matches!(&nodes[*i], NodeRef::Tuple(fields)
                        if fields.len() == 2 && matches!(&nodes[fields[0]], NodeRef::Op(NumOp::Core(Op::Lit(zero)), _)
                            if zero.root().shape() == Shape::Int && &*zero.root().ints() == [0])) => {
                        let NodeRef::Tuple(fields) = &nodes[*i] else { unreachable!() };
                        format!("{} head", expressions[fields[1]])
                    }
                    NodeRef::Op(op, i) => self.op(op, &expressions[*i], &shapes[*i])?,
                }
            };
            let mut depth = match node {
                NodeRef::Input => 0,
                NodeRef::Tuple(fields) => fields.iter().map(|&i| depths[i]).max().unwrap_or(0) + 1,
                NodeRef::Op(_, i) => depths[*i] + 1,
            };
            if paths[index].is_some() { depth = 0; }
            // Keep generated scalar syntax within the parser's recursion budget.
            // Short expressions retain their existing spelling. Naming an intermediate
            // changes no graph edges and also bounds repeated string copying.
            // Field paths, units and constants cost no computation; writing them twice
            // compiles to the same graph. All other shared values keep one explicit binding.
            if (uses[index] > 1 || depth > max_depth) && paths[index].is_none() && !matches!(node, NodeRef::Op(NumOp::Core(Op::Unit | Op::Lit(_)), _)) {
                let name = format!("v{next}"); next += 1;
                bindings += &format!("let {name} = {expression} in ");
                expression = name;
                depth = 0;
            }
            depths.push(depth);
            // The match and shallow-head spellings can inspect a predecessor's input.
            // Other inputs can be released at their last reader.
            if !self.shallow {
                let mut release = |i: usize| {
                    remaining[i] -= 1;
                    if remaining[i] == 0 { expressions[i] = String::new(); }
                };
                match node {
                    NodeRef::Tuple(fields) => for &i in *fields { release(i); },
                    NodeRef::Op(NumOp::Core(Op::MapSum(_)), _) | NodeRef::Input => {},
                    NodeRef::Op(_, i) => release(*i),
                }
            }
            expressions.push(expression);
        }
        Ok((pattern, format!("{bindings}{}", expressions[graph.output()])))
    }

    fn op(&mut self, op: &NumOp, x: &str, shape: &Shape) -> Result<String, String> {
        let pair = |c: String, name: &str, left: bool| if left { format!("({c}, {x}) {name}") } else { format!("({x}, {c}) {name}") };
        let suffix = match op {
            NumOp::Core(core) => match core {
                Op::Field(i) => return Ok(format!("{x}.{i}")),
                Op::Lit(v) => return self.constant(v.root()),
                Op::Unit => return Ok("()".into()),
                Op::Pattern(_) => return Ok(x.into()),
                Op::Weave => return Err("weave has no surface spelling".into()),
                // Its pair was spelled with the `range` in place (see `ranged` in `lambda`).
                Op::GatherRange => "gather".into(),
                Op::Inject(tag, lanes) => {
                    let mut resolved = lanes.clone();
                    resolved[*tag] = Some(shape.clone());
                    if let Some((name, variants)) = self.types.iter().find(|(_, variants)| {
                        variants.len() == resolved.len() && variants.iter().zip(&resolved).all(|((_, s), lane)| lane.as_ref() == Some(s))
                    }) { format!("inject {name}::{}", variants[*tag].0) }
                    else { format!("inject {}::V{tag}", self.enum_name(lanes)?) }
                }
                Op::Branch(n) => format!("branch {n}"),
                Op::Chunk(n) => format!("chunk {n}"),
                Op::MapList(body) => {
                    let Shape::List(elem) = shape else { return Err("map needs a list".into()) };
                    let (p, b) = self.lambda(body, elem)?;
                    format!("map ({p} -> {b})")
                }
                Op::Fold(body) | Op::FoldScan(body) => {
                    let Shape::Prod(fs) = shape else { return Err("fold needs a pair".into()) };
                    let Shape::List(elem) = &fs[1] else { return Err("fold needs a list".into()) };
                    let (p, b) = self.lambda(body, &Shape::Prod(vec![fs[0].clone(), *elem.clone()]))?;
                    format!("{} ({p} -> {b})", if matches!(core, Op::Fold(_)) { "fold" } else { "foldscan" })
                }
                Op::MapSum(arms) => {
                    let Shape::Sum(lanes) = shape else { return Err("match needs a sum".into()) };
                    arms.iter().map(|(tag, body)| {
                        let (p, b) = self.lambda(body, &lanes[*tag])?;
                        Ok(format!("map_variant {tag} ({p} -> {b})"))
                    }).collect::<Result<Vec<_>, String>>()?.join(" ")
                }
                Op::Unwrap => "unwrap".into(), Op::CapSum => "cap_sum".into(), Op::Enlist => "enlist".into(),
                Op::CapList => "cap_list".into(), Op::Clone => "clone".into(),
                Op::Transpose => "transpose".into(), Op::Zip => "zip".into(), Op::Flatten => "flatten".into(),
                Op::Unweave => "unweave".into(), Op::Gather => "gather".into(), Op::Range => "range".into(),
                Op::Iota => "iota".into(), Op::Filter => "filter".into(), Op::Hash => "hash".into(),
                Op::Select => "select".into(), Op::Append => "append".into(), Op::Len => "len".into(), Op::Cut => "cut".into(),
            },
            NumOp::Arith(a) => match a {
                ArithOp::Bin(b) => bin(*b).into(),
                ArithOp::BinImm(b, c) => return Ok(pair(scalar(*c)?, bin(*b), false)),
                ArithOp::ImmBin(c, b) => return Ok(pair(scalar(*c)?, bin(*b), true)),
                ArithOp::Bits(b) => bits(*b).into(),
                ArithOp::BitsImm(b, c) => return Ok(pair(c.to_string(), bits(*b), false)),
                ArithOp::ImmBits(c, b) => return Ok(pair(c.to_string(), bits(*b), true)),
                ArithOp::Shift(s, n) => format!("{} {n}", match s { ShiftOp::ShlB64 => "shl_b64", ShiftOp::ShrB64 => "shr_b64", ShiftOp::RotlB64 => "rotl_b64", ShiftOp::RotrB64 => "rotr_b64" }),
                ArithOp::Neg => "neg".into(), ArithOp::ToFloat => "to_float".into(),
                ArithOp::Reduce(r) => format!("fold_{}", red(*r)), ArithOp::Scan(r) => format!("scan_{}", red(*r)),
            },
            NumOp::Cmp(c) => match c {
                CmpOp::Rel(p) => pred(*p).into(),
                CmpOp::RelImm(p, c) => return Ok(pair(scalar(*c)?, pred(*p), false)),
                CmpOp::Min => "min".into(), CmpOp::Max => "max".into(),
                CmpOp::MinImm(c) => return Ok(pair(scalar(*c)?, "min", false)),
                CmpOp::MaxImm(c) => return Ok(pair(scalar(*c)?, "max", false)),
                CmpOp::SortBy => "sort_by".into(), CmpOp::SortLimit(n) => format!("sort_limit {n}"),
                CmpOp::Adjacent => "adjacent".into(), CmpOp::Find => "find".into(),
            },
            NumOp::Text(TextOp::ParseInt) => "parse_int".into(),
            NumOp::Text(TextOp::Split(byte)) => {
                if *byte >= 128 || *byte == b'"' || *byte == b'\\' { return Err(format!("split byte {byte} has no string spelling")); }
                format!("split \"{}\"", char::from(*byte))
            }
            NumOp::Host(h) => {
                let name = h.0.name();
                if super::lookup(name).is_some_and(|f| std::sync::Arc::ptr_eq(&f, &h.0)) {
                    let arg = if matches!(h.0.input(), Shape::Prod(fs) if fs.len() == 1) { format!("{x}.0") } else { x.into() };
                    return Ok(format!("{arg} call {name}"));
                }
                // Compare the word's graph, including host Arc identity. A replaced registration
                // must never silently print the new function under the old graph's name.
                let scope = super::base_scope();
                if let Some(word) = super::base_words().find_map(|word| {
                    let graph = corgi::parse_ml_in(&format!("input call {word}"), &scope).ok()?;
                    // Only a whole one-node word spells this host call. A word that merely
                    // contains the kernel may also compute something before or after it.
                    let mut b = Builder::default();
                    let input = b.input();
                    let output = b.add(op.clone(), vec![input]);
                    (graph == b.finish(output)).then_some(word)
                }) { format!("call {word}") }
                else { return Err(format!("host word {name} is not registered with this identity")); }
            }
        };
        Ok(format!("{x} {suffix}"))
    }

    fn constant(&mut self, field: Field<'_>) -> Result<String, String> {
        let shape = field.shape();
        if shape == Shape::Unit { return Ok("()".into()); }
        let mut rows = self.literal_rows(field, &shape, false)?;
        if rows.len() != 1 { return Err("expected one literal row".into()); }
        Ok(rows.pop().unwrap())
    }

    /// Format a column at a time. The diagnostic graph can also show raw float bits and sum lanes.
    fn literal_rows(&mut self, field: Field<'_>, shape: &Shape, graph: bool) -> Result<Vec<String>, String> {
        if field.len() == 0 { return Ok(Vec::new()); }
        let child = |i| field.child(i).expect("field matches its shape");
        Ok(match shape {
            Shape::Opaque(_) => unreachable!("literal values are concrete"),
            Shape::Int => field.ints().iter().map(i64::to_string).collect(),
            Shape::Float => field.floats().iter().map(|&x| {
                if graph && !x.is_finite() { Ok(format!("float_bits(0x{:016x})", x.to_bits())) }
                else { float(x) }
            }).collect::<Result<_, _>>()?,
            Shape::Unit => vec!["()".into(); field.len()],
            Shape::Prod(fields) => {
                let mut rows = vec![Vec::new(); field.len()];
                for (i, s) in fields.iter().enumerate() {
                    let column = self.literal_rows(child(i), s, graph)?;
                    for (row, item) in rows.iter_mut().zip(column) { row.push(item); }
                }
                rows.into_iter().map(tuple).collect()
            }
            Shape::List(elem) => {
                let ends = field.ends();
                let starts = std::iter::once(0).chain(ends.iter().copied());
                let spans = starts.zip(ends.iter()).map(|(a, &b)| a as usize..b as usize);
                if !graph && **elem == Shape::Int {
                    let ints = child(0).ints();
                    spans.map(|span| int_list(&ints[span])).collect()
                } else {
                    let items = self.literal_rows(child(0), elem, graph)?;
                    let mut rows = Vec::with_capacity(field.len());
                    for span in spans {
                        if !graph && span.is_empty() {
                            rows.push(format!("[] : List({})", self.shape(elem)?));
                        } else {
                            rows.push(format!("[{}]", items[span].join(", ")));
                        }
                    }
                    rows
                }
            }
            Shape::Sum(_) if !graph => return Err("sum literal has no constant spelling".into()),
            Shape::Sum(shapes) => {
                let mut lanes = Vec::with_capacity(shapes.len());
                for (i, s) in shapes.iter().enumerate() {
                    lanes.push(self.literal_rows(child(i), s, graph)?.into_iter());
                }
                field.tags().iter().map(|&tag| {
                    let item = lanes[tag as usize].next().expect("validated lane coverage");
                    format!("lane {tag} ({item})")
                }).collect()
            }
        })
    }
}

// Corgi has no escapes, but DDP scans backslashes as escapes. Lists spell
// quotes, backslashes and control bytes without that ambiguity.
fn int_list(ints: &[i64]) -> String {
    let bytes: Result<Vec<_>, _> = ints.iter().copied().map(u8::try_from).collect();
    if let Ok(bytes) = bytes {
        if let Ok(text) = std::str::from_utf8(&bytes) {
            if text.chars().all(|c| !c.is_control() && c != '"' && c != '\\') { return format!("\"{text}\""); }
        }
    }
    format!("[{}]", ints.iter().map(i64::to_string).collect::<Vec<_>>().join(", "))
}

fn tuple(fields: Vec<String>) -> String { format!("({})", fields.join(", ")) }
fn bin(op: BinOp) -> &'static str { match op { BinOp::Add => "add", BinOp::Sub => "sub", BinOp::Mul => "mul", BinOp::Div => "div", BinOp::Rem => "rem" } }
fn bits(op: BitOp) -> &'static str { match op { BitOp::AddB64 => "add_b64", BitOp::SubB64 => "sub_b64", BitOp::MulB64 => "mul_b64", BitOp::And => "and", BitOp::Or => "or", BitOp::Xor => "xor" } }
fn pred(op: Pred) -> &'static str { match op { Pred::Eq => "eq", Pred::Ne => "ne", Pred::Lt => "lt", Pred::Le => "le", Pred::Gt => "gt", Pred::Ge => "ge" } }
fn red(op: Red) -> &'static str { match op { Red::Add => "add", Red::Mul => "mul", Red::Min => "min", Red::Max => "max", Red::All => "all", Red::Any => "any" } }
fn float(x: f64) -> Result<String, String> {
    if !x.is_finite() { return Err(format!("float bits 0x{:016x} have no literal spelling", x.to_bits())); }
    let mut s = x.to_string();
    if !s.contains(['.', 'e', 'E']) { s += ".0"; }
    Ok(s)
}
fn scalar(s: Scalar) -> Result<String, String> {
    match s {
        Scalar::Int(i) => Ok(i.to_string()),
        Scalar::Float(_) => float(s.as_float().unwrap()),
    }
}

fn pattern(shape: &Shape, path: &mut Vec<usize>, read: &BTreeSet<Vec<usize>>, reuse: &Names, names: &mut Names) -> String {
    if read.contains(path) {
        if *shape == Shape::Unit { names.insert(path.clone(), "()".into()); return "()".into(); }
        let free = |name: &String| !names.values().any(|n| n == name);
        // A generated name also keeps clear of the ones still to be reused.
        let name = reuse.get(path).filter(|n| free(n)).cloned().unwrap_or_else(|| (names.len()..)
            .map(|n| if n < 26 { char::from(b'a' + n as u8).to_string() } else { format!("a{n}") })
            .find(|n| free(n) && !reuse.values().any(|r| r == n)).unwrap());
        names.insert(path.clone(), name.clone());
        return name;
    }
    if !read.iter().any(|p| p.starts_with(path)) { return "_".into(); }
    if let Shape::Prod(fields) = shape {
        return tuple(fields.iter().enumerate().map(|(i, s)| {
            path.push(i); let p = pattern(s, path, read, reuse, names); path.pop(); p
        }).collect());
    }
    "_".into()
}

fn path_name(path: &[usize], names: &BTreeMap<Vec<usize>, String>) -> Option<String> {
    (0..=path.len()).rev().find_map(|n| names.get(&path[..n]).map(|name| {
        format!("{name}{}", path[n..].iter().map(|i| format!(".{i}")).collect::<String>())
    }))
}

/// This form is deliberately diagnostic. In particular, it does not claim that a host name
/// identifies its implementation or that a reference literal can be read back by ML.
fn graph_text(graph: &G) -> String {
    let mut lines = Vec::new();
    for (i, node) in graph.nodes().enumerate() {
        let expression = match node {
            NodeRef::Input => "input".into(),
            NodeRef::Tuple(fields) => tuple(fields.iter().map(|f| format!("%{f}")).collect()),
            NodeRef::Op(op, input) => {
                let x = format!("%{input}");
                match op {
                    NumOp::Core(Op::Lit(value)) => format!("constant {}", value_text(value.root())),
                    NumOp::Core(Op::Pattern(p)) => format!("{x} check {p}"),
                    NumOp::Core(Op::Weave) => format!("{x} weave"),
                    NumOp::Core(Op::Inject(tag, lanes)) => format!("{x} inject lane {tag} of [{}]", lanes.iter().map(|s| s.as_ref().map(ToString::to_string).unwrap_or_else(|| "payload shape".into())).collect::<Vec<_>>().join(", ")),
                    NumOp::Core(Op::MapList(body) | Op::Fold(body) | Op::FoldScan(body)) => {
                        let name = match op { NumOp::Core(Op::MapList(_)) => "map", NumOp::Core(Op::Fold(_)) => "fold", _ => "foldscan" };
                        format!("{x} {name} {{\n{}\n}}", indent(&graph_text(body)))
                    }
                    NumOp::Core(Op::MapSum(arms)) => format!("{x} map sum {{\n{}\n}}", arms.iter().map(|(tag, body)| format!("  lane {tag} {{\n{}\n  }}", indent(&indent(&graph_text(body))))).collect::<Vec<_>>().join("\n")),
                    NumOp::Host(h) => format!("{x} host {} : {} -> {} (implementation identity required)", h.0.name(), h.0.input(), h.0.output()),
                    NumOp::Arith(ArithOp::BinImm(b, c)) => format!("({x}, {}) {}", graph_scalar(*c), bin(*b)),
                    NumOp::Arith(ArithOp::ImmBin(c, b)) => format!("({}, {x}) {}", graph_scalar(*c), bin(*b)),
                    NumOp::Cmp(CmpOp::RelImm(p, c)) => format!("({x}, {}) {}", graph_scalar(*c), pred(*p)),
                    NumOp::Cmp(CmpOp::MinImm(c)) => format!("({x}, {}) min", graph_scalar(*c)),
                    NumOp::Cmp(CmpOp::MaxImm(c)) => format!("({x}, {}) max", graph_scalar(*c)),
                    NumOp::Text(TextOp::Split(byte)) => format!("{x} split byte {byte}"),
                    _ => Printer::default().op(op, &x, &Shape::Unit).expect("all remaining kernels have a shape-independent surface spelling"),
                }
            }
        };
        lines.push(format!("%{i} = {expression}"));
    }
    lines.push(format!("return %{}", graph.output()));
    lines.join("\n")
}

fn graph_scalar(s: Scalar) -> String { scalar(s).unwrap_or_else(|bits| bits) }

fn indent(text: &str) -> String { text.lines().map(|s| format!("  {s}")).collect::<Vec<_>>().join("\n") }

fn value_text(field: Field<'_>) -> String {
    let shape = field.shape();
    let rows = Printer::default().literal_rows(field, &shape, true).expect("graph text covers all shapes");
    format!("{shape} [{}]", rows.join(", "))
}

fn check_text(original: &G, shape: &Shape, text: &str) -> Check {
    let check = || -> Result<Check, String> {
        // Use the real DDP slot reader, including its lambda boundaries, comments and
        // registered-word scope. Typing below supplies the original slot's input shape.
        let statements = crate::parse::pipe::parse(&format!("let printed = input 0 | map({text});"));
        let [crate::parse::Stmt::Let(_, crate::parse::Expr::Map(_, lambda))] = statements.as_slice() else {
            return Err("printed text did not read back as one DDP lambda".into());
        };
        let parsed = lambda.graph()?.as_ref();
        let expected = corgi::shape_of(original, shape)?;
        let actual = corgi::shape_of(parsed, shape).map_err(|e| format!("printed text did not type at {shape}: {e}"))?;
        if expected != actual { return Err(format!("output shape changed from {expected} to {actual}")); }
        let parsed = corgi::compile(parsed.clone(), shape)?;
        let parsed = parsed.graph();
        if corgi::compile(original.clone(), shape)?.graph() == parsed { return Ok(Check::Exact); }
        if !shape.is_concrete() { return Ok(Check::Unchecked("sampling requires a concrete shape".into())); }
        let mut seed = 0x5eed_d1ff_c0de_2026;
        for rows in [0, 1, 17, 64] {
            let mut h = Heap::new();
            let input = generated(&mut h, shape, rows, &mut seed);
            let copy = h.share(&input);
            let a = h.eval(original, copy)?;
            let b = h.eval(parsed, input)?;
            if h.rows(&a) != h.rows(&b) { return Err(format!("row count differs on the {rows}-row batch")); }
            // First row at which the two equal-length columns disagree.
            let indices: Vec<_> = (0..h.rows(&a)).collect();
            if let Some(row) = h.equal_idx(&a, &b, &indices, &indices).iter().position(|&d| d != 0) {
                return Err(format!("output differs at row {row} of the {rows}-row batch (seed 0x5eedd1ffc0de2026)"));
            }
        }
        Ok(Check::Sampled)
    };
    match std::panic::catch_unwind(std::panic::AssertUnwindSafe(check)) {
        Ok(Ok(result)) => result,
        Ok(Err(error)) => Check::Failed(error),
        Err(panic) => {
            let message = panic.downcast_ref::<String>().map(String::as_str)
                .or_else(|| panic.downcast_ref::<&str>().copied()).unwrap_or("no message");
            Check::Failed(format!("DDP parsing or evaluation panicked: {message}"))
        }
    }
}

pub(crate) fn generated(h: &mut Heap, shape: &Shape, rows: usize, seed: &mut u64) -> Handle {
    fn next(seed: &mut u64) -> u64 {
        *seed ^= *seed << 13; *seed ^= *seed >> 7; *seed ^= *seed << 17; *seed
    }
    match shape {
        Shape::Opaque(_) => unreachable!("sampling requires a concrete shape"),
        Shape::Int => h.i64((0..rows).map(|_| (next(seed) % 12) as i64 - 3).collect()),
        Shape::Float => h.f64((0..rows).map(|_| ((next(seed) % 25) as f64 - 12.0) / 4.0).collect()),
        Shape::Unit => h.unit(rows),
        Shape::Prod(fs) => {
            let fields: Vec<_> = fs.iter().map(|s| generated(h, s, rows, seed)).collect();
            h.prod(fields)
        },
        Shape::List(elem) => {
            let mut total = 0;
            let ends = (0..rows).map(|_| { total += (next(seed) % 5) as usize; total }).collect::<Vec<_>>();
            let elems = generated(h, elem, total, seed);
            h.list_from_ends(ends, elems).unwrap()
        }
        Shape::Sum(lanes) => {
            let tags: Vec<_> = (0..rows).map(|_| (next(seed) % lanes.len() as u64) as usize).collect();
            let values = lanes.iter().enumerate().map(|(t, s)| generated(h, s, tags.iter().filter(|&&i| i == t).count(), seed)).collect();
            h.sum_from_tags(tags, values).unwrap()
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;

    fn checked(src: &str, shape: Shape) -> String {
        let lambda = Lambda::new(src.into(), &super::super::base_scope());
        checked_lambda(&lambda, shape)
    }

    fn checked_lambda(lambda: &Lambda, shape: Shape) -> String {
        let printed = print(lambda, Some(&shape), true);
        match printed.check {
            Check::Exact | Check::Sampled => {}
            Check::Failed(e) | Check::Unchecked(e) => panic!("{}: {e}", printed.text),
        }
        assert!(!printed.fallback, "{}", printed.text);
        assert_eq!(printed.text, print(lambda, Some(&shape), true).text);
        printed.text
    }

    fn graph_lambda(graph: G) -> Lambda { Lambda { src: "this is deliberately not the graph".into(), graph: Ok(Arc::new(graph)), added_by: None } }
    fn ints(n: usize) -> Shape { Shape::Prod(vec![Shape::Int; n]) }
    fn list(s: Shape) -> Shape { Shape::List(Box::new(s)) }

    #[test]
    fn authoritative_mask_and_composition() {
        let shape = Shape::Prod(vec![ints(3), ints(2)]);
        let identity = Lambda::new("input".into(), &corgi::Scope::default());
        let mut composed = Lambda::compose("arg", &[(&identity, "arg".into())], |names| {
            let x = &names[0]; format!("(({x}.0.0, {x}.0.1, {x}.0.2), ((), {x}.1.1))")
        });
        composed.src = "let arg = input in ()".into();
        assert_eq!(checked_lambda(&composed, shape.clone()), "((a, b, c), (_, d)) -> ((a, b, c), ((), d))");
        let mut b = Builder::default(); let x = b.input();
        let key = b.add(Op::Field(0), vec![x]);
        let val = b.add(Op::Field(1), vec![x]);
        let kept = b.add(Op::Field(1), vec![val]);
        let unit = b.add(Op::Unit, vec![x]);
        let val = b.tuple(vec![unit, kept]);
        let out = b.tuple(vec![key, val]);
        assert_eq!(checked_lambda(&graph_lambda(b.finish(out)), shape), "(a, (_, b)) -> (a, ((), b))");
    }

    #[test]
    fn shared_nodes_and_singletons() {
        let text = checked("let (x, y) = input in let sum = (x, y) add in (sum, sum neg)", ints(2));
        assert_eq!(text, "a -> let v0 = a add in (v0, v0 neg)");
        assert_eq!(checked("let (x) = input in (x)", ints(1)), "a -> a");
    }

    #[test]
    fn operators_and_immediates_keep_operand_order() {
        checked("(3, input) sub", Shape::Int);
        checked("(1.25, input) div", Shape::Float);
        use corgi::{build, eval_graph};
        let input = build(|h| {
            let v = h.i64(vec![1, 2, 3, 3, 2, 1]);
            h.list_from_ends(vec![3, 3, 6], v).unwrap()
        }).unwrap();
        for word in ["eq", "ne"] {
            for literal in ["[1, 2, 3]", "[] : List(int)"] {
                for src in [format!("(input, {literal}) {word}"), format!("({literal}, input) {word}")] {
                    let source = corgi::parse_ml(&src).unwrap();
                    let graph = corgi::optimize(&source);
                    assert!(graph_text(&graph).lines().any(|line| line.ends_with(&format!(" {word}"))));
                    let text = checked_lambda(&graph_lambda(graph), list(Shape::Int));
                    let statements = crate::parse::pipe::parse(&format!("let printed = input 0 | map({text});"));
                    let [crate::parse::Stmt::Let(_, crate::parse::Expr::Map(_, lambda))] = statements.as_slice() else {
                        panic!("expected a map with one lambda for {text}");
                    };
                    let actual = eval_graph(lambda.graph().unwrap(), input.clone());
                    assert_eq!(actual, eval_graph(&source, input.clone()), "{src} printed as {text}");
                }
            }
        }
    }

    #[test]
    fn constants_are_complete_and_strings_have_no_fake_escapes() {
        for src in ["-9223372036854775808", "-0.0", "[1.0, -0.0]", "[] : List(float)", "[(1, [2, 3]), (4, [])]", "[34, 92, 10, 255]", r#""\""#] {
            checked(src, Shape::Int);
        }
        let long = format!("\"{}\"", "a".repeat(100));
        assert!(checked(&long, Shape::Int).contains(&long));
    }

    #[test]
    fn diagnostic_literal_consumes_sum_lanes_in_order() {
        let mut h = corgi::Heap::new();
        let lanes = vec![h.u8(vec![42, 7]), h.f64(vec![-0.0, f64::INFINITY]), h.unit(0)];
        let sum = h.sum_from_tags(vec![1, 0, 0, 1], lanes).unwrap();
        let list = h.list_stride(4, 1, sum).unwrap();
        let limits = corgi::Limits { input_bytes: 1024, loaded_bytes: 4096, nodes: 5, rows: 9, depth: 2 };
        let words = corgi::write(&mut h, &list, limits).unwrap();
        let literal = corgi::ValidatedValue::from_words(words, limits).unwrap();
        assert!(Printer::default().constant(literal.root()).is_err());
        assert!(value_text(literal.root()).ends_with(
            "[[lane 1 (-0.0), lane 0 (42), lane 0 (7), lane 1 (float_bits(0x7ff0000000000000))]]"));
    }

    struct Host { shape: Shape, name: &'static str }
    impl corgi::HostKernel for Host {
        fn name(&self) -> &str { self.name }
        fn input(&self) -> &Shape { &self.shape }
        fn output(&self) -> &Shape { &self.shape }
        fn eval(&self, _: &mut corgi::Heap<'_>, input: corgi::Handle) -> corgi::Handle { input }
    }

    #[test]
    fn registered_words_use_the_actual_kernel_identity() {
        for (shape, name, text, input) in [
            (ints(1), "printer_unary", "input call printer_unary", Shape::Int),
        ] {
            let f: super::super::Function = Arc::new(Host { shape, name });
            super::super::register(Arc::clone(&f));
            let mut scope = super::super::base_scope(); scope.word(name, super::super::function_word(&f)).unwrap();
            let l = Lambda::new(text.into(), &scope);
            assert!(checked_lambda(&l, input.clone()).contains(&format!("call {name}")));
            super::super::register(Arc::new(Host { shape: f.input().clone(), name }));
            let printed = print(&l, Some(&input), true);
            assert!(printed.fallback);
            assert!(printed.text.contains("implementation identity required"));
            assert!(matches!(printed.check, Check::Unchecked(_)));
        }
    }

    #[test]
    fn bit_length_word_round_trips() {
        let lambda = Lambda::new("input call bit_length".into(), &super::super::base_scope());
        assert!(checked_lambda(&lambda, Shape::Int).contains("call bit_length"));
    }

    #[test]
    fn unsupported_nodes_have_readable_graphs() {
        let mut b = Builder::default(); let x = b.input(); let out = b.add(Op::Weave, vec![x]);
        let l = graph_lambda(b.finish(out));
        let shape = Shape::Prod(vec![list(Shape::Int), list(Shape::Int), list(Shape::Int)]);
        let printed = print(&l, Some(&shape), true);
        assert!(printed.fallback);
        assert!(printed.text.contains("%1 = %0 weave\nreturn %1"));
        assert!(!printed.text.contains("Node"));
        let mut b = Builder::default(); let x = b.input();
        let out = b.add(CmpOp::RelImm(Pred::Gt, Scalar::float(f64::INFINITY)), vec![x]);
        let printed = print(&graph_lambda(b.finish(out)), Some(&Shape::Float), true);
        assert!(printed.fallback);
        assert!(printed.text.contains("0x7ff0000000000000"));
        assert!(printed.text.contains(" gt"));
        let unknown = print(&l, None, true);
        assert!(unknown.fallback);
        assert!(matches!(unknown.check, Check::Unchecked(_)));
    }

    #[test]
    fn first_difference_in_a_batch() {
        let mut h = Heap::new();
        let a = h.i64(vec![1, 1, 2, 4]);
        let b = h.i64(vec![1, 2, 2, 3]);
        let rows: Vec<_> = (0..h.rows(&a)).collect();
        assert_eq!(h.equal_idx(&a, &b, &rows, &rows).iter().position(|&d| d != 0), Some(1));
        assert!(h.equal_idx(&a, &a, &rows, &rows).iter().all(|&d| d == 0));
    }

    #[test]
    fn checker_rejects_parse_shape_and_value_errors() {
        let graph = corgi::optimize(&corgi::parse_ml("(input, 1) add").unwrap());
        for text in ["broken syntax", "input -> ()", "input -> (input, 2) add"] {
            assert!(matches!(check_text(&graph, &Shape::Int, text), Check::Failed(_)), "{text}");
        }
        assert!(matches!(check_text(&graph, &Shape::Int, "input -> (input, 1) add"), Check::Exact));
    }
}
