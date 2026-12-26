//! Run a DDIR program over each scope of another DDIR program.
//! cargo run --release -p interactive --example optimizer -- query.ddp

use interactive::scope_ir::{Item, Node, Program, Ref, Scope, Source};
use interactive::{lower, parse, server, shapes};
use std::collections::{HashMap, HashSet};

fn lower(text: &str) -> Program {
    lower::lower_tree(parse::pipe::parse(text))
}

fn main() {
    let path = std::env::args().nth(1).expect("usage: optimizer <program.ddp>");
    let mut program = lower(&std::fs::read_to_string(path).unwrap());
    println!("Lowered ({} operators)", program.op_count());
    program.dump();
    optimize(&mut program);
    println!("Rewritten ({} operators)", program.op_count());
    program.dump();
}

fn optimize(program: &mut Program) {
    let check = |p: &Program| {
        let (s, problems) = shapes::infer(p, &|_| None);
        assert!(problems.unknown.is_empty() && problems.conflicts.is_empty(), "{problems:?}");
        s.exports
    };
    let before = check(program);
    rewrite(&mut program.root, &lower(include_str!("optimize.ddp")));
    assert_eq!(before, check(program));
}

// IDs are local item positions. Intern boundary references separately, so
// two uses of the same child port agree and two different ports never do.
#[derive(Default)]
struct Boundary(Vec<Ref>);

impl Boundary {
    fn id(&mut self, r: &Ref) -> i64 {
        if let Ref::Local(i) = r {
            return *i as i64;
        }
        let i = self.0.iter().position(|x| x == r).unwrap_or_else(|| {
            self.0.push(r.clone());
            self.0.len() - 1
        });
        -1 - i as i64
    }
}

fn rewrite(scope: &mut Scope, optimizer: &Program) {
    let mut boundary = Boundary::default();
    let mut terms = Vec::new();
    let mut roots = Vec::new();
    let mut operators = HashMap::new();
    for (i, item) in scope.items.iter_mut().enumerate() {
        let node = match item {
            Item::Sub(child) => {
                rewrite(child, optimizer);
                for import in &child.imports {
                    if let Source::Parent(r) = &import.from {
                        roots.push(boundary.id(r).to_string());
                    }
                }
                continue;
            }
            Item::Op(node) => node,
        };
        // Intern the operator without its operands. Node equality includes
        // the compiled scalar graphs, the limit on a reduce and join strictness.
        let mut op = node.clone();
        let mut kids = Vec::new();
        op.for_each_ref(|r| {
            kids.push(boundary.id(r).to_string());
            *r = Ref::Local(0);
        });
        let tag = match op {
            Node::Arrange(_) => "inject(0,tuple())".to_string(),
            Node::Reduce { .. } => format!("inject(1,{})", operators.entry(op).or_insert(i)),
            Node::Inspect { .. } => format!("inject(2,{i})"),
            Node::Linear { .. } => format!("inject(4,{})", operators.entry(op).or_insert(i)),
            _ => format!("inject(3,{})", operators.entry(op).or_insert(i)),
        };
        terms.push(format!("{i} val=tuple({tag},list({}))", kids.join(",")));
    }
    if terms.is_empty() {
        return;
    }
    for r in scope.exports.iter().map(|e| &e.value).chain(scope.binds.iter().map(|b| &b.value)) {
        roots.push(boundary.id(r).to_string());
    }
    let traces = scope
        .imports
        .iter()
        .enumerate()
        .filter(|(_, i)| matches!(i.from, Source::Trace(_)))
        .map(|(i, _)| boundary.id(&Ref::Import(i)).to_string())
        .collect();
    let result = server::evaluate(timely::Config::thread(), optimizer, &[terms, roots, traces]);
    let mut names = HashMap::new();
    for (from, to, diff) in result["names"].rows() {
        assert_eq!(diff, 1);
        let (from, to) = (from.parse::<i64>().unwrap(), to.parse::<i64>().unwrap());
        assert!(to <= from);
        assert_eq!(names.insert(from, to), None);
    }
    let mut keep: HashSet<_> = result["keep"]
        .rows()
        .into_iter()
        .map(|(id, _, diff)| {
            assert_eq!(diff, 1);
            id.parse::<i64>().unwrap()
        })
        .collect();

    // DDIR picks disjoint chains. Assemble them in dependency order, so
    // the input of each link already carries all its predecessors' steps.
    let mut links = result["fuse"].rows().into_iter().map(|(to, from, diff)| {
        assert_eq!(diff, 1);
        (to.parse::<usize>().unwrap(), from.parse::<usize>().unwrap())
    }).collect::<Vec<_>>();
    links.sort_unstable();
    for (to, from) in links {
        let (before, after) = scope.items.split_at_mut(to);
        let Item::Op(Node::Linear { input: src, ops: prefix }) = &mut before[from] else { unreachable!() };
        let Item::Op(Node::Linear { input, ops }) = &mut after[0] else { unreachable!() };
        let Ref::Local(i) = input else { unreachable!() };
        assert_eq!(names[&(*i as i64)], from as i64);
        assert!(keep.remove(&(from as i64)));
        *input = src.clone();
        prefix.append(ops);
        std::mem::swap(prefix, ops);
    }

    // Keep surviving operators and labels. Renumber surviving references,
    // including imports on the child side and exports on the parent side.
    let mut new = HashMap::new();
    scope.items = std::mem::take(&mut scope.items)
        .into_iter()
        .enumerate()
        .filter_map(|(i, item)| {
            if matches!(item, Item::Op(_)) && !keep.contains(&(i as i64)) {
                return None;
            }
            new.insert(i, new.len());
            Some(item)
        })
        .collect();
    scope.labels = std::mem::take(&mut scope.labels)
        .into_iter()
        .enumerate()
        .filter_map(|(i, label)| new.contains_key(&i).then_some(label))
        .collect();
    scope.names.retain(|(_, r)| match r {
        Ref::Local(i) => keep.contains(&names[&(*i as i64)]),
        _ => true,
    });
    scope.for_each_ref(|r| match r {
        Ref::Local(i) => {
            let id = names[&(*i as i64)];
            *r = if id < 0 { boundary.0[(-1 - id) as usize].clone() } else { Ref::Local(new[&(id as usize)]) };
        }
        Ref::ChildExport(i, _) => *i = new[i],
        _ => {}
    });
}

#[cfg(test)]
mod tests;
