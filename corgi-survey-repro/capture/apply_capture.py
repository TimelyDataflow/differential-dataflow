"""Capture patch (measurement only) on a `git archive` of 9018d09e: `apply_capture.py <tree>`.

Every merge survey prints a line `SURVEY idx .. label .. rows_a .. rows_b .. view_ns .. survey_ns ..`.
Each spine-owning operator prints `SPINE <name>@<address> install=<program>` once, when built.
With `DDIR_CAPTURE_SIG=<file of call signatures>` and `DDIR_CAPTURE_DIR=<dir>`, the surveys at those indices
write both sides' whole rows `Prod([keys, vals, Prod(time lanes)])` in corgi's byte encoding, to
`<dir>/pair-<idx>-a.bin` and `-b.bin`, and their diffs to `-a.diffs.bin` and `-b.diffs.bin`.
"""
import sys
root = sys.argv[1] + '/'

def patch(f, pairs):
    s = open(root + f).read()
    for old, new in pairs:
        assert s.count(old) == 1, (f, old)
        s = s.replace(old, new)
    open(root + f, 'w').write(s)

LABEL = '''
/// Measurement only: the label of the operator that owns the spine being merged, and the program
/// being installed.
pub mod capture_label {
    use std::cell::RefCell;
    thread_local! {
        static LABEL: RefCell<String> = RefCell::new(String::new());
        static INSTALL: RefCell<String> = RefCell::new(String::new());
    }
    /// The label.
    pub fn get() -> String { LABEL.with(|l| l.borrow().clone()) }
    /// The program being installed.
    pub fn install() -> String { INSTALL.with(|l| l.borrow().clone()) }
    /// Set the program being installed.
    pub fn set_install(name: &str) { INSTALL.with(|l| *l.borrow_mut() = name.to_string()); }
    /// Sets the label until dropped, then restores the one before.
    pub struct Guard(String);
    /// Set the label until the guard drops.
    pub fn guard(label: &str) -> Guard { Guard(LABEL.with(|l| std::mem::replace(&mut *l.borrow_mut(), label.to_string()))) }
    impl Drop for Guard { fn drop(&mut self) { let prev = std::mem::take(&mut self.0); LABEL.with(|l| *l.borrow_mut() = prev); } }
}
'''
s = open(root + 'differential-dataflow/src/trace/chunk/mod.rs').read()
open(root + 'differential-dataflow/src/trace/chunk/mod.rs', 'w').write(s + LABEL)

CL = "crate::trace::chunk::capture_label"
patch('differential-dataflow/src/operators/arrange/arrangement.rs', [
    ("    let stream = stream.unary_frontier(pact, name, move |_capability, info| {\n",
     f"    let stream = stream.unary_frontier(pact, name, move |_capability, info| {{\n        let __label = format!(\"{{}}@{{:?}}\", name, info.address);\n        eprintln!(\"SPINE {{}} install={{}}\", __label, {CL}::install());\n"),
    ("        let mut prev_frontier = Antichain::from_elem(Tr::Time::minimum());\n\n        move |(input, frontier), output| {\n",
     f"        let mut prev_frontier = Antichain::from_elem(Tr::Time::minimum());\n\n        move |(input, frontier), output| {{\n            let _label = {CL}::guard(&__label);\n"),
])
patch('differential-dataflow/src/operators/reduce.rs', [
    ("        trace.stream.unary_frontier(Pipeline, name, move |_capability, operator_info| {\n",
     f"        trace.stream.unary_frontier(Pipeline, name, move |_capability, operator_info| {{\n            let __label = format!(\"{{}}@{{:?}}\", name, operator_info.address);\n            eprintln!(\"SPINE {{}} install={{}}\", __label, {CL}::install());\n"),
    ("            let mut source_lower = Antichain::from_elem(<Tr1::Time as Timestamp>::minimum());\n\n            move |(input, frontier), output| {\n",
     f"            let mut source_lower = Antichain::from_elem(<Tr1::Time as Timestamp>::minimum());\n\n            move |(input, frontier), output| {{\n                let _label = {CL}::guard(&__label);\n"),
])
DL = "differential_dataflow::trace::chunk::capture_label"
patch('interactive/src/server/install.rs', [
    ("    ) -> Result<(), String> {\n        if root_width == 0 || as_of.len() > root_width {\n",
     f"    ) -> Result<(), String> {{\n        {DL}::set_install(name);\n        if root_width == 0 || as_of.len() > root_width {{\n"),
])
patch('interactive/src/server/sources.rs', [
    ("    pub(super) fn install_source(&mut self, worker: &mut Worker, name: &str, shape: RowShape) -> (ServerInput, usize, ProbeHandle<HostTime>) {\n",
     f"    pub(super) fn install_source(&mut self, worker: &mut Worker, name: &str, shape: RowShape) -> (ServerInput, usize, ProbeHandle<HostTime>) {{\n        {DL}::set_install(&format!(\"source:{{name}}\"));\n"),
])
patch('interactive/src/runtime/chunk.rs', [
    ("        let mut h = Heap::new();\n        let (r1, d1) = c1.view(&mut h);\n        let (r2, d2) = c2.view(&mut h);\n        let runs = h.survey(&r1, &r2);\n",
     "        let __start = std::time::Instant::now();\n        let mut h = Heap::new();\n        let (r1, d1) = c1.view(&mut h);\n        let (r2, d2) = c2.view(&mut h);\n        let __view = __start.elapsed();\n        let __start = std::time::Instant::now();\n        let runs = h.survey(&r1, &r2);\n        capture::record(n1, n2, __view, __start.elapsed(), &c1, &c2);\n"),
    ("#[cfg(test)]\nmod test {", '''/// Measurement only: every merge survey, and the inputs of chosen ones.
mod capture {
    use std::cell::{Cell, RefCell};
    use std::collections::HashSet;
    use super::*;
    thread_local! {
        static NEXT: Cell<u64> = Cell::new(0);
        static WANT: RefCell<Option<(HashSet<String>, String, std::collections::HashMap<String, u64>)>> = RefCell::new(None);
    }
    /// Whether to write this call: its `(label, rows_a, rows_b, occurrence)` is listed in the
    /// file `DDIR_CAPTURE_SIG` (tab separated), so calls are found by what they are, not by
    /// their position, which can differ between runs.
    fn want(label: &str, n1: usize, n2: usize) -> Option<String> {
        WANT.with(|w| {
            let mut w = w.borrow_mut();
            if w.is_none() {
                let set = std::env::var("DDIR_CAPTURE_SIG").ok().map(|p| std::fs::read_to_string(p).unwrap().lines().map(|l| l.to_string()).collect()).unwrap_or_default();
                *w = Some((set, std::env::var("DDIR_CAPTURE_DIR").unwrap_or_default(), std::collections::HashMap::new()));
            }
            let (set, dir, seen) = w.as_mut().unwrap();
            let key = format!("{label}\t{n1}\t{n2}");
            let k = seen.entry(key.clone()).or_insert(0u64);
            let sig = format!("{key}\t{k}");
            *k += 1;
            set.contains(&sig).then(|| dir.clone())
        })
    }
    fn write<T, R: CorgiDiff>(path: String, c: &CorgiChunk<T, R>) {
        let rows = CValue::Prod(vec![c.keys().clone(), c.vals().clone(), c.times().value()]);
        let mut bytes = Vec::with_capacity(corgi::bytes::length_in_bytes(&rows));
        corgi::bytes::write_to(&rows, &mut bytes).unwrap();
        std::fs::write(format!("{path}.bin"), bytes).unwrap();
        let mut bytes = Vec::with_capacity(corgi::bytes::length_in_bytes(&c.0.diffs));
        corgi::bytes::write_to(&c.0.diffs, &mut bytes).unwrap();
        std::fs::write(format!("{path}.diffs.bin"), bytes).unwrap();
    }
    pub(super) fn record<T, R: CorgiDiff>(n1: usize, n2: usize, view: std::time::Duration, survey: std::time::Duration, c1: &CorgiChunk<T, R>, c2: &CorgiChunk<T, R>) {
        let idx = NEXT.with(|n| { let i = n.get(); n.set(i + 1); i });
        let label = differential_dataflow::trace::chunk::capture_label::get();
        eprintln!("SURVEY idx {idx} label {} rows_a {n1} rows_b {n2} view_ns {} survey_ns {}", if label.is_empty() { "-" } else { &label }, view.as_nanos(), survey.as_nanos());
        if let Some(dir) = want(if label.is_empty() { "-" } else { &label }, n1, n2) {
            write(format!("{dir}/pair-{idx:05}-a"), c1);
            write(format!("{dir}/pair-{idx:05}-b"), c2);
        }
    }
}

#[cfg(test)]
mod test {'''),
])
patch('interactive/src/server/progress.rs', [
    ("    fn compact_to(&mut self, trace: &str, frontier: Antichain<HostTime>) -> Result<(), String> {\n        let name = trace.to_string();\n",
     f"    fn compact_to(&mut self, trace: &str, frontier: Antichain<HostTime>) -> Result<(), String> {{\n        let name = trace.to_string();\n        let _label = {DL}::guard(&format!(\"compact:{{name}}\"));\n"),
])
patch('differential-dataflow/src/trace/implementations/spine_fueled.rs', [
    ("    fn set_logical_compaction(&mut self, frontier: AntichainRef<B::Time>) {\n", "    fn set_logical_compaction(&mut self, frontier: AntichainRef<B::Time>) {\n        let _label = crate::trace::chunk::capture_label::guard(&format!(\"spine@{:?}\", self.operator.address));\n"),
    ("    fn set_physical_compaction(&mut self, frontier: AntichainRef<'_, B::Time>) {\n", "    fn set_physical_compaction(&mut self, frontier: AntichainRef<'_, B::Time>) {\n        let _label = crate::trace::chunk::capture_label::guard(&format!(\"spine@{:?}\", self.operator.address));\n"),
    ("    fn exert(&mut self) {\n", "    fn exert(&mut self) {\n        let _label = crate::trace::chunk::capture_label::guard(&format!(\"spine@{:?}\", self.operator.address));\n"),
    ("    fn insert(&mut self, span: Span<Self::Time, B>) {\n", "    fn insert(&mut self, span: Span<Self::Time, B>) {\n        let _label = crate::trace::chunk::capture_label::guard(&format!(\"spine@{:?}\", self.operator.address));\n"),
])
print("capture applied")
