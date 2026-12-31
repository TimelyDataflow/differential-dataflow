//! Structural rewrites and item compaction within each scope.

use crate::ir::{Lambda, LinearOp, Reducer};
use crate::scope_ir::{Item, Node, Ref, Scope, Source};
use crate::shapes::{ItemShapes, ScopeShapes};

/// Optimize this scope (and, recursively, its children) in place. Merge each child's identical
/// exports, then iterate these rewrites to a fixed point:
///
/// - collapse an `Arrange` whose input is already an arrangement
///   (an `Arrange` or a `Reduce`);
/// - deduplicate structurally identical operators and child scopes;
/// - fuse a `Linear` into its `Linear` input when it is that input's only
///   consumer. Deduplication comes first so fusion cannot hide shared prefixes;
/// - flatten a `Concat` into its only consumer when that consumer is also a `Concat`.
///
/// All are *within-scope*: a scope boundary is a semantic barrier,
/// so nothing merges or moves across one.
/// Observations are made before items are removed or renumbered.
pub(super) fn optimize_scope(scope: &mut Scope, path: &str, observe: &mut super::Observe<'_>) -> bool {
    // Items are in dependency order. Give each child its predecessors' final export
    // slots before interning its imports, or a permutation travels one sibling per round.
    let mut changed = scope.intern_local_imports();
    let mut slots = vec![Vec::new(); scope.items.len()];
    let redirect = |r: &mut Ref, remap: &[Vec<usize>]| {
        if let Ref::ChildExport(i, e) = r { *e = remap[*i][*e]; }
    };
    for (i, item) in scope.items.iter_mut().enumerate() {
        item.for_each_ref(|r| redirect(r, &slots));
        if let Item::Sub(child) = item {
            changed |= optimize_scope(child, &format!("{path}/{}", child.name), observe);
            slots[i] = merge_exports(child);
            changed |= slots[i].iter().enumerate().any(|(old, new)| old != *new);
        }
    }
    scope.for_each_result_ref(|r| redirect(r, &slots));
    let ordinals = super::item_ordinals(scope);
    let mut note = |scope: &Scope, action: &'static str, from, to| observe(path, scope, &ordinals, action, from, to);
    let mut dead: Vec<bool> = vec![false; scope.items.len()];
    loop {
        let again = collapse_arranges(scope, &mut dead, &mut note)
            | dedup(scope, &mut dead, &mut note)
            | fuse(scope, &mut dead, &mut note);
        if !again { break; }
        changed = true;
    }
    compact(scope, &dead);
    changed
}

/// Read each value that a child exports through one slot. Deduplication in the child can leave
/// several. They would keep readers here from looking identical, and two that pass on one
/// grandchild's export have one spelling in DDP, so a printed plan could not tell them apart.
/// Order slots by the surviving references because a scope's structural key includes export order.
fn merge_exports(child: &mut Scope) -> Vec<usize> {
    let mut exports: Vec<_> = std::mem::take(&mut child.exports).into_iter().enumerate().collect();
    exports.sort_by(|(_, a), (_, b)| a.value.cmp(&b.value));
    let mut slots = vec![0; exports.len()];
    let mut seen = std::collections::HashMap::new();
    for (old, export) in exports {
        let next = child.exports.len();
        let slot = *seen.entry((export.value.clone(), export.shape.clone())).or_insert(next);
        if slot == next { child.exports.push(export); }
        slots[old] = slot;
    }
    slots
}

/// Count, for each item, the references to it (`Local` or `ChildExport`)
/// from LIVE holders only. Dead items keep their (stale, already-redirected-
/// around) input refs until `compact`, and counting those would make a
/// single-consumer item look shared — blocking fusion after its consumer
/// chain has partially fused (e.g. the middle of a three-op linear chain
/// dies into its consumer, and its stale input ref still counts against
/// the head, so the chain never finishes fusing).
pub(super) fn use_counts(scope: &Scope, dead: &[bool]) -> Vec<usize> {
    let mut counts = vec![0usize; scope.items.len()];
    let mut tally = |r: &Ref| match r {
        Ref::Local(i) | Ref::ChildExport(i, _) => counts[*i] += 1,
        Ref::Import(_) | Ref::Var(_) => {},
    };
    for (i, item) in scope.items.iter().enumerate() {
        if dead[i] { continue; }
        match item {
            Item::Op(node) => match node {
                Node::Linear { input, .. } | Node::Arrange(input)
                | Node::Reduce { input, .. } | Node::Inspect { input, .. } => tally(input),
                Node::Join { left, right, .. } => { tally(left); tally(right); },
                Node::HalfJoin { stream, arrangement, .. } => { tally(stream); tally(arrangement); },
                Node::Concat(refs) => for r in refs { tally(r); },
            },
            Item::Sub(child) => for imp in &child.imports {
                if let Source::Parent(r) = &imp.from { tally(r); }
            },
        }
    }
    for b in &scope.binds { tally(&b.value); }
    for e in &scope.exports { tally(&e.value); }
    counts
}

/// `Arrange` of an arrangement (an `Arrange` or `Reduce` item) is redundant.
fn collapse_arranges(scope: &mut Scope, dead: &mut [bool], note: &mut dyn FnMut(&Scope, &'static str, usize, usize)) -> bool {
    let mut changed = false;
    let mut remap: Vec<_> = (0..scope.items.len()).collect();
    for i in 0..scope.items.len() {
        if dead[i] { continue; }
        let Item::Op(Node::Arrange(Ref::Local(j))) = &scope.items[i] else { continue };
        let j = remap[*j];
        if !dead[j] && matches!(&scope.items[j], Item::Op(n) if n.indexed()) {
            note(scope, "removed redundant arrange", i, j);
            remap[i] = j;
            dead[i] = true;
            changed = true;
        }
    }
    if changed { scope.for_each_ref(|r| if let Ref::Local(i) = r { *i = remap[*i]; }); }
    changed
}

/// A fragment test's key set is redundant when it reads a `distinct` of unit values. That
/// `distinct` holds each key once, as `()` with diff 1, exactly the set the test builds. Over
/// other values a key can have several rows, and the set stays.
pub(super) struct KeySets { sets: [Lambda; 2], distinct: Lambda }

impl KeySets {
    /// The patterns to collapse, if any scope has a candidate. Only then are shapes needed.
    pub(super) fn find(scope: &Scope) -> Option<Self> {
        let this = KeySets {
            // The test's value pattern is `_` or, naming the unit value, `()`.
            sets: ["_", "()"].map(crate::reducers::key_set),
            distinct: crate::parse::Reducer::Distinct.lambda(),
        };
        this.any(scope).then_some(this)
    }

    /// The `distinct` that `item` reads, if `item` is a key set over one.
    fn source(&self, items: &[Item], item: &Item) -> Option<usize> {
        let Item::Op(Node::Reduce { input: Ref::Local(j), reducer: Reducer::Expr(set), limit: Some(1) }) = item else { return None };
        let Item::Op(Node::Reduce { reducer: Reducer::Expr(distinct), limit: None, .. }) = &items[*j] else { return None };
        (self.sets.contains(set) && *distinct == self.distinct).then_some(*j)
    }

    fn any(&self, scope: &Scope) -> bool {
        scope.items.iter().any(|item| match item {
            Item::Sub(child) => self.any(child),
            Item::Op(_) => self.source(&scope.items, item).is_some(),
        })
    }

    pub(super) fn collapse(&self, scope: &mut Scope, shapes: &ScopeShapes, path: &str, observe: &mut super::Observe<'_>) -> bool {
        let mut changed = false;
        for (item, shapes) in scope.items.iter_mut().zip(&shapes.items) {
            if let (Item::Sub(child), ItemShapes::Sub(shapes)) = (item, shapes) {
                changed |= self.collapse(child, shapes, &format!("{path}/{}", child.name), observe);
            }
        }
        let ordinals = super::item_ordinals(scope);
        let mut dead = vec![false; scope.items.len()];
        let mut remap: Vec<_> = (0..scope.items.len()).collect();
        for i in 0..scope.items.len() {
            let Some(j) = self.source(&scope.items, &scope.items[i]) else { continue };
            if shapes.of(&Ref::Local(j)).is_some_and(|s| s.pair().is_ok_and(|(_, val)| val == corgi::Shape::Unit)) {
                observe(path, scope, &ordinals, "removed key set of a distinct", i, j);
                remap[i] = j;
                dead[i] = true;
            }
        }
        if !dead.contains(&true) { return changed; }
        scope.for_each_ref(|r| if let Ref::Local(i) = r { *i = remap[*i]; });
        compact(scope, &dead);
        true
    }
}

/// Group a `distinct` of `(k, ())` rows by `k`. Each `k` has one such row, so the groups are the same,
/// and the result stays an index that readers by `k` can use. Rows with a real value keep the
/// grouping by whole row, as one key can have many of them.
pub(super) struct UnitDistincts { keyed: Lambda, distinct: Lambda, row: Lambda }

impl UnitDistincts {
    /// The pattern to rewrite, if any scope has a candidate. Only then are shapes needed.
    pub(super) fn find(scope: &Scope) -> Option<Self> {
        let this = UnitDistincts {
            keyed: crate::reducers::whole_row_key(),
            distinct: crate::parse::Reducer::Distinct.lambda(),
            row: crate::reducers::whole_row(),
        };
        this.any(scope).then_some(this)
    }

    /// The items of the `distinct` that ends at `i`: its first map, its arrange and its reduce.
    fn parts(&self, items: &[Item], i: usize) -> Option<[usize; 3]> {
        let maps = |ops: &[LinearOp], lambda: &Lambda| matches!(ops, [LinearOp::Project(p)] if p == lambda);
        let Item::Op(Node::Linear { input: Ref::Local(reduce), ops }) = &items[i] else { return None };
        if !maps(ops, &self.row) { return None; }
        let Item::Op(Node::Reduce { input: Ref::Local(arrange), reducer: Reducer::Expr(distinct), limit: None }) = &items[*reduce] else { return None };
        let Item::Op(Node::Arrange(Ref::Local(first))) = &items[*arrange] else { return None };
        let Item::Op(Node::Linear { ops, .. }) = &items[*first] else { return None };
        (*distinct == self.distinct && maps(ops, &self.keyed)).then_some([*first, *arrange, *reduce])
    }

    fn any(&self, scope: &Scope) -> bool {
        scope.items.iter().enumerate().any(|(i, item)| match item {
            Item::Sub(child) => self.any(child),
            Item::Op(_) => self.parts(&scope.items, i).is_some(),
        })
    }

    pub(super) fn regroup(&self, scope: &mut Scope, shapes: &ScopeShapes, path: &str, observe: &mut super::Observe<'_>) {
        for (item, shapes) in scope.items.iter_mut().zip(&shapes.items) {
            if let (Item::Sub(child), ItemShapes::Sub(shapes)) = (item, shapes) {
                self.regroup(child, shapes, &format!("{path}/{}", child.name), observe);
            }
        }
        let ordinals = super::item_ordinals(scope);
        let mut dead = vec![false; scope.items.len()];
        let counts = use_counts(scope, &dead);
        let mut remap: Vec<_> = (0..scope.items.len()).collect();
        for i in 0..scope.items.len() {
            let Some(parts @ [first, arrange, reduce]) = self.parts(&scope.items, i) else { continue };
            // Another reader of these items wants them as they are.
            if parts.iter().any(|&j| counts[j] != 1) { continue; }
            if !shapes.of(&Ref::Local(i)).is_some_and(|s| s.pair().is_ok_and(|(_, val)| val == corgi::Shape::Unit)) { continue; }
            observe(path, scope, &ordinals, "grouped a distinct of unit values by key", i, reduce);
            let Item::Op(Node::Linear { input, .. }) = &scope.items[first] else { unreachable!() };
            scope.items[arrange] = Item::Op(Node::Arrange(input.clone()));
            remap[i] = reduce;
            dead[first] = true;
            dead[i] = true;
            // A name for a step within the `distinct` names rows that are gone.
            scope.names.retain(|(_, r)| !matches!(r, Ref::Local(k) if parts.contains(k)));
        }
        if !dead.contains(&true) { return; }
        scope.for_each_ref(|r| if let Ref::Local(i) = r { *i = remap[*i]; });
        compact(scope, &dead);
    }
}

/// Fuse single-use chains of linears and trees of concats.
fn fuse(scope: &mut Scope, dead: &mut [bool], note: &mut dyn FnMut(&Scope, &'static str, usize, usize)) -> bool {
    let counts = use_counts(scope, dead);
    let mut changed = false;
    // Start at each tree's root so a long chain copies each leaf only once.
    // A shared concat stays a leaf here and can still flatten its own inputs.
    for i in (0..scope.items.len()).rev() {
        if dead[i] { continue; }
        let Item::Op(Node::Concat(inputs)) = &scope.items[i] else { continue };
        let expand = |r: &Ref| {
            let Ref::Local(j) = *r else { return None };
            if counts[j] != 1 { return None; }
            let Item::Op(Node::Concat(parts)) = &scope.items[j] else { return None };
            Some((j, parts))
        };
        if !inputs.iter().any(|r| expand(r).is_some()) { continue; }
        let mut pending: Vec<_> = inputs.iter().rev().collect();
        let mut flat = Vec::new();
        while let Some(r) = pending.pop() {
            if let Some((j, parts)) = expand(r) {
                note(scope, "flattened", j, i);
                dead[j] = true;
                pending.extend(parts.iter().rev());
            } else {
                flat.push(r.clone());
            }
        }
        scope.items[i] = Item::Op(Node::Concat(flat));
        changed = true;
    }

    // Fuse a `Linear` into its `Linear` input when it is the only consumer.
    for i in 0..scope.items.len() {
        if dead[i] { continue; }
        let Item::Op(Node::Linear { input: Ref::Local(j), .. }) = &scope.items[i] else { continue };
        let j = *j;
        if dead[j] || counts[j] != 1 { continue; }
        if !matches!(scope.items[j], Item::Op(Node::Linear { .. })) { continue; }
        note(scope, "fused", j, i);
        let Item::Op(Node::Linear { input: inner_input, ops: mut fused }) =
            std::mem::replace(&mut scope.items[j], Item::Op(Node::Concat(Vec::new()))) else { unreachable!() };
        let Item::Op(Node::Linear { ops, .. }) = &mut scope.items[i] else { unreachable!() };
        fused.append(ops);
        scope.items[i] = Item::Op(Node::Linear { input: inner_input, ops: fused });
        dead[j] = true;
        changed = true;
    }
    scope.names.retain(|(_, r)| !matches!(r, Ref::Local(k) if dead[*k]));
    changed
}

/// Rewrite inputs before keying each item, so duplicate chains merge in one walk.
/// Children are already optimized. Keep the first item's text and labels.
fn dedup(scope: &mut Scope, dead: &mut [bool], note: &mut dyn FnMut(&Scope, &'static str, usize, usize)) -> bool {
    let mut seen = std::collections::HashMap::new();
    let mut redirects: Vec<usize> = (0..scope.items.len()).collect();
    let rewrite = |r: &mut Ref, redirects: &[usize]| {
        if let Ref::Local(i) | Ref::ChildExport(i, _) = r { *i = redirects[*i]; }
    };
    for (i, item) in scope.items.iter_mut().enumerate() {
        if dead[i] { continue; }
        item.for_each_ref(|r| rewrite(r, &redirects));
        redirects[i] = *seen.entry(item.key()).or_insert(i);
        dead[i] = redirects[i] != i;
    }
    scope.for_each_result_ref(|r| rewrite(r, &redirects));
    let mut changed = false;
    for (i, &first) in redirects.iter().enumerate() {
        if i != first { note(scope, "merged", i, first); changed = true; }
    }
    changed
}

/// Drop dead items and remap every item-indexed `Ref` to the compacted
/// positions. Dead items have no remaining live readers.
pub(super) fn compact(scope: &mut Scope, dead: &[bool]) {
    let mut remap = vec![usize::MAX; scope.items.len()];
    let mut next = 0;
    for (i, &d) in dead.iter().enumerate() {
        if !d { remap[i] = next; next += 1; }
    }
    if scope.labels.len() == scope.items.len() {
        let mut keep = dead.iter().map(|d| !d);
        scope.labels.retain(|_| keep.next().unwrap());
    }
    let mut keep = dead.iter().map(|d| !d);
    scope.items.retain(|_| keep.next().unwrap());
    scope.for_each_ref(|r| match r {
        Ref::Local(i) | Ref::ChildExport(i, _) => {
            assert!(remap[*i] != usize::MAX, "compact: a reference points at a dead item");
            *i = remap[*i];
        },
        Ref::Import(_) | Ref::Var(_) => {},
    });
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{ir::LinearOp, scope_ir::{Bind, Export}};

    /// Reordering s0's exports swaps s1's imports, then its exports, and so on.
    /// Each sibling must see the preceding one's final slots in the same walk.
    #[test]
    fn forwarded_exports_settle_in_one_walk() {
        let mut program = crate::lower::lower_tree(crate::parse::pipe::parse(r#"
            input i : (int, int);
            input j : (int, int);
            s0: { let a = j; let b = i; }
            s1: { let a = s0::a; let b = s0::b; }
            s2: { let a = s1::a; let b = s1::b; }
            output a = s2::a;
            output b = s2::b;
        "#));
        let root = &mut program.root;
        assert!(optimize_scope(root, "root", &mut |_, _, _, _, _, _| {}));
        assert!(!root.intern_imports());
        assert!(!optimize_scope(root, "root", &mut |_, _, _, _, _, _| {}));
        assert_eq!(root.exports[0].value, Ref::ChildExport(2, 1));
        assert_eq!(root.exports[1].value, Ref::ChildExport(2, 0));
    }

    #[test]
    fn dedup_chains_in_one_walk() {
        let mut scope = Scope::new(crate::scope_ir::ScopeKind::Region, "root");
        let mut inputs = [Ref::Import(0), Ref::Import(0)];
        for _ in 0..128 {
            for (input, names) in inputs.iter_mut().zip(["(k, v)", "(p, q)"]) {
                let lambda = Lambda::new(format!("let {names} = input in {names}"), &corgi::Scope::default());
                scope.items.push(Item::Op(Node::Linear { input: input.clone(), ops: vec![LinearOp::Project(lambda)] }));
                *input = Ref::Local(scope.items.len() - 1);
            }
        }
        scope.binds.push(Bind { var: 0, value: inputs[1].clone() });
        scope.exports.push(Export { name: "out".into(), value: inputs[1].clone(), shape: None });
        let mut dead = vec![false; scope.items.len()];
        assert!(dedup(&mut scope, &mut dead, &mut |_, _, _, _| {}));
        assert_eq!(dead.iter().filter(|&&d| d).count(), 128);
        assert_eq!(scope.binds[0].value, inputs[0]);
        assert_eq!(scope.exports[0].value, inputs[0]);
        assert!(!dedup(&mut scope, &mut dead, &mut |_, _, _, _| {}));
        compact(&mut scope, &dead);
        assert_eq!(scope.items.len(), 128);
    }
}
