"""Step timers for DDIR's positions merge (measurement only), on a `git archive` of the new
commit: `apply_mp_steps.py <tree> <positions_steps.py>`. Replaces `merge_positions.rs` with its
timed copy, and marks `CorgiChunk::merge`'s view, readout and suffix (with one readout for pieces
and suffix: `suffix`, then `readout and drop`); the cumulative totals go to
stderr as `MPSTEP <step> marks <n> ms <t>` lines, at most every 250 ms."""
import subprocess, sys
tree, gen = sys.argv[1], sys.argv[2]
mp = tree + '/interactive/src/runtime/merge_positions.rs'
subprocess.run([sys.executable, gen, mp, mp], check=True)
f = tree + '/interactive/src/runtime/chunk.rs'
s = open(f).read()
def rep(old, new):
    global s
    assert s.count(old) == 1, old
    s = s.replace(old, new)
rep("        let mut h = Heap::new();\n        let (r1, d1) = c1.view(&mut h);\n        let (r2, d2) = c2.view(&mut h);\n        let merged = merge_positions::merge(",
    "        merge_positions::steps::start();\n        let mut h = Heap::new();\n        let (r1, d1) = c1.view(&mut h);\n        let (r2, d2) = c2.view(&mut h);\n        merge_positions::steps::mark(\"view\");\n        let merged = merge_positions::merge(")
PRINT = '''        thread_local! { static PRINTED: std::cell::Cell<Option<std::time::Instant>> = const { std::cell::Cell::new(None) }; }
        PRINTED.with(|p| {
            if p.get().is_none_or(|t| t.elapsed() > std::time::Duration::from_millis(250)) {
                p.set(Some(std::time::Instant::now()));
                for (name, n, t) in merge_positions::steps::totals() { eprintln!("MPSTEP {name}\\tmarks {n}\\tms {:.1}", t.as_secs_f64() * 1e3); }
            }
        });
'''
if "Self::read_all(h, &input, parts)" in s:
    # One readout for the pieces and the suffix, which also drops the heap.
    rep("        let input = CValue::Prod(vec![c1.values(), c2.values()]);\n",
        "        merge_positions::steps::mark(\"suffix\");\n        let input = CValue::Prod(vec![c1.values(), c2.values()]);\n")
    rep("        let mut chunks = Self::read_all(h, &input, parts);\n",
        "        let mut chunks = Self::read_all(h, &input, parts);\n        merge_positions::steps::mark(\"readout and drop\");\n")
    rep("        out.extend(chunks);\n    }\n", "        out.extend(chunks);\n" + PRINT + "    }\n")
    open(f, 'w').write(s)
    print("mp steps applied (one readout)")
    sys.exit(0)
rep("        for (r, d) in merged.pieces { out.push_back(Self::read(&mut h, r, d)); }\n",
    "        for (r, d) in merged.pieces { out.push_back(Self::read(&mut h, r, d)); }\n        merge_positions::steps::mark(\"readout\");\n")
rep("            None => {}\n        }\n    }\n",
    '''            None => {}
        }
        drop(h);
        merge_positions::steps::mark("suffix and drop");
        thread_local! { static PRINTED: std::cell::Cell<Option<std::time::Instant>> = const { std::cell::Cell::new(None) }; }
        PRINTED.with(|p| {
            if p.get().is_none_or(|t| t.elapsed() > std::time::Duration::from_millis(250)) {
                p.set(Some(std::time::Instant::now()));
                for (name, n, t) in merge_positions::steps::totals() { eprintln!("MPSTEP {name}\\tmarks {n}\\tms {:.1}", t.as_secs_f64() * 1e3); }
            }
        });
    }
''')
open(f, 'w').write(s)
print("mp steps applied")
