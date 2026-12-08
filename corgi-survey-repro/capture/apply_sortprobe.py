"""A sort probe (measurement only): `apply_sortprobe.py <corgi checkout copy> <ddir tree>`.

Patches a copy of corgi 915dfcc3 (`<copy>/corgi/src/flat/...`) and a DDIR tree that already has
`apply_ingest.py head` applied, and points the DDIR tree's corgi at the copy with a `[patch]`.

In corgi, while the probe is on, `Heap::sort_rows` notes: its set-up (ties, labels, positions) and
its final pass over the labels (`starts`); and at the top product, for each position among its
fields, the rows still tied and their runs on entry, the packing attempt (`packed`: the bits of
each leaf field it examined, how many fields it packed, and its time), and the time to sort that
position (a packed word by `by_words`, or one field by `sort_at`). In DDIR, ingest turns the probe
on around its `sort_rows` and prints one tab-separated line a call:
`SORTPROBE <unix ns> <rows> <shape> <note>|<note>|...`."""
import sys
corgi, tree = sys.argv[1], sys.argv[2]

def patch(f, pairs):
    s = open(f).read()
    for old, new in pairs:
        assert s.count(old) == 1, (f, old)
        s = s.replace(old, new)
    open(f, 'w').write(s)

flat = corgi + '/corgi/src/flat/'
s = open(flat + 'mod.rs').read()
s += '''
/// Measurement only: notes from the sort, while on.
pub mod probe {
    use std::cell::{Cell, RefCell};
    thread_local! {
        static ON: Cell<bool> = const { Cell::new(false) };
        static DEPTH: Cell<usize> = const { Cell::new(0) };
        static NOTES: RefCell<Vec<String>> = const { RefCell::new(Vec::new()) };
    }
    /// Turn the probe on or off.
    pub fn on(b: bool) { ON.with(|o| o.set(b)); }
    /// Whether the probe is on.
    pub fn active() -> bool { ON.with(|o| o.get()) }
    /// Whether the probe is on at the top product.
    pub fn top() -> bool { active() && DEPTH.with(|d| d.get()) == 1 }
    /// Enter or leave a product's sort.
    pub fn enter() { DEPTH.with(|d| d.set(d.get() + 1)); }
    /// Leave a product's sort.
    pub fn leave() { DEPTH.with(|d| d.set(d.get() - 1)); }
    /// Note `s`, if on.
    pub fn note(s: String) { if active() { NOTES.with(|n| n.borrow_mut().push(s)); } }
    /// The notes so far, cleared.
    pub fn take() -> Vec<String> { NOTES.with(|n| std::mem::take(&mut *n.borrow_mut())) }
}
'''
open(flat + 'mod.rs', 'w').write(s)

patch(flat + 'kernels/order.rs', [
    ("        let m = ends.total();\n        let mut ties = Vec::new();\n",
     "        let __t = std::time::Instant::now();\n        let m = ends.total();\n        let mut ties = Vec::new();\n"),
    ("        let ties = sort::prune(keep, ties);\n        let (_, sorted) = self.sort_at(",
     "        let ties = sort::prune(keep, ties);\n        crate::flat::probe::note(format!(\"setup ns={}\", __t.elapsed().as_nanos()));\n        let (_, sorted) = self.sort_at("),
    ("        let starts = (0..m).map(|q| labels[q] as usize == q).collect();\n        (index, starts, sorted)\n",
     "        let __t = std::time::Instant::now();\n        let starts = (0..m).map(|q| labels[q] as usize == q).collect();\n        crate::flat::probe::note(format!(\"starts ns={}\", __t.elapsed().as_nanos()));\n        (index, starts, sorted)\n"),
])
patch(flat + 'kernels/order/sort.rs', [
    ("        let mut out: Vec<V> = Vec::new();\n        // A product of no fields (unit) has all its rows equal: each run stays whole.\n",
     "        crate::flat::probe::enter();\n        let mut out: Vec<V> = Vec::new();\n        // A product of no fields (unit) has all its rows equal: each run stays whole.\n"),
    ("        while i < kids.len() && !ties.is_empty() {\n            match self.packed(&kids[i..], at, o.index) {\n",
     "        while i < kids.len() && !ties.is_empty() {\n            let __top = crate::flat::probe::top();\n            let (__tied, __runs): (usize, usize) = (ties.iter().map(|&(a, b)| b - a).sum(), ties.len());\n            let __t = std::time::Instant::now();\n            let __packed = self.packed(&kids[i..], at, o.index);\n            let __pack_ns = __t.elapsed().as_nanos();\n            let __t = std::time::Instant::now();\n            let __i = i;\n            let __fields = __packed.as_ref().map_or(1, |p| p.1.len());\n            match __packed {\n"),
    ("                    let (t, v) = self.sort_at(kids[i], at, o, ties, Ask { last: last && i + 1 == kids.len(), ..ask });\n                    ties = prune(keep, t);\n                    out.extend(v);\n                    i += 1;\n                }\n            }\n        }\n",
     "                    let (t, v) = self.sort_at(kids[i], at, o, ties, Ask { last: last && i + 1 == kids.len(), ..ask });\n                    ties = prune(keep, t);\n                    out.extend(v);\n                    i += 1;\n                }\n            }\n            if __top { crate::flat::probe::note(format!(\"field i={__i} packed={__fields} tied={__tied} runs={__runs} pack_ns={__pack_ns} sort_ns={} tried={}\", __t.elapsed().as_nanos(), LAST_TRY.with(|t| t.take()))); }\n        }\n        crate::flat::probe::leave();\n"),
    ("        let mut fields: Vec<(Vec<u64>, u64, u32)> = Vec::new();\n        let mut used = 0;\n",
     "        let mut fields: Vec<(Vec<u64>, u64, u32)> = Vec::new();\n        let mut used = 0;\n        let mut __tried: Vec<String> = Vec::new();\n"),
    ("            let NodeKind::Leaf { col, .. } = self.hdrs[kid].kind else { break };\n",
     "            let NodeKind::Leaf { col, .. } = self.hdrs[kid].kind else { __tried.push(\"nonleaf\".into()); break };\n"),
    ("            if used + bits > 64 { break; }\n",
     "            __tried.push(bits.to_string());\n            if used + bits > 64 { break; }\n"),
    ("        if fields.len() < 2 { return None; }\n",
     "        LAST_TRY.with(|t| t.set(__tried.join(\",\")));\n        if fields.len() < 2 { return None; }\n"),
    ("/// A field packed into a sort word: its node, its least word, and its bits.\n",
     "thread_local! { static LAST_TRY: std::cell::Cell<String> = const { std::cell::Cell::new(String::new()) }; }\n\n/// A field packed into a sort word: its node, its least word, and its bits.\n"),
])

ddir = tree + '/interactive/src/runtime/chunk.rs'
patch(ddir, [
    ("    let (perm, starts) = h.sort_rows(&rows, Ends::Affine(Affine::stride(n, 1)));\n    ingest_timer::mark(\"sort\");\n",
     "    corgi::flat::probe::on(true);\n    let __shape = format!(\"{:?}\", h.shape(&rows));\n    let (perm, starts) = h.sort_rows(&rows, Ends::Affine(Affine::stride(n, 1)));\n    corgi::flat::probe::on(false);\n    ingest_timer::mark(\"sort\");\n    eprintln!(\"SORTPROBE\\t{}\\t{n}\\t{__shape}\\t{}\", std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_nanos(), corgi::flat::probe::take().join(\"|\"));\n    ingest_timer::mark(\"probe print\");\n"),
])
cargo = tree + '/Cargo.toml'
s = open(cargo).read()
s += '\n[patch."https://github.com/frankmcsherry/WIP"]\ncorgi = { path = "%s/corgi" }\n' % corgi
open(cargo, 'w').write(s)
print("sort probe applied")
