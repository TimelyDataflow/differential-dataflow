"""Distinct counts for every merge survey (measurement only), on a tree that apply_capture.py has
patched: `apply_distinct.py <tree> <crate>`. It inlines the crate's `src/distinct.rs` into the
capture module, and each merge survey prints, for each leaf column of keys, values and times, a
tab-separated line `DISTINCT idx label leaf rows_a rows_b distinct_a distinct_b distinct_both min
max bits runs_a runs_b`. Nothing is written to disk but the server's log."""
import sys
tree, crate = sys.argv[1], sys.argv[2]
f = tree + '/interactive/src/runtime/chunk.rs'
s = open(f).read()
distinct = open(crate + '/src/distinct.rs').read()
old = "    pub(super) fn record<T, R: CorgiDiff>("
new = "    mod distinct {\n" + distinct + "\n    }\n\n" + old
assert s.count(old) == 1
s = s.replace(old, new)
old = "        if let Some(dir) = want("
new = '''        {
            let rows = |c: &CorgiChunk<T, R>| CValue::Prod(vec![c.keys().clone(), c.vals().clone(), c.times().value()]);
            let label = if label.is_empty() { "-" } else { &label };
            for (leaf, s) in distinct::row_leaves(&rows(c1), &rows(c2)) {
                eprintln!("DISTINCT\\t{idx}\\t{label}\\t{leaf}\\t{}\\t{}\\t{}\\t{}\\t{}\\t{}\\t{}\\t{}\\t{}\\t{}", s.rows_a, s.rows_b, s.distinct_a, s.distinct_b, s.distinct_both, s.min, s.max, s.bits, s.runs_a, s.runs_b);
            }
        }
        if let Some(dir) = want('''
assert s.count(old) == 1
s = s.replace(old, new)
open(f, 'w').write(s)
print("distinct applied")
