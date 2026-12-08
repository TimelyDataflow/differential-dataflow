"""Totals of the positions merge timers (last MPSTEP line per step) from server logs, grouped."""
import sys, collections
for path in sys.argv[1:]:
    last = {}
    for line in open(path):
        if line.startswith("MPSTEP "):
            name, marks, ms = line[7:].rstrip("\n").split("\t")
            last[name] = (int(marks.split()[1]), float(ms.split()[1]))
    groups = collections.OrderedDict()
    def add(g, v): groups[g] = (groups.get(g, (0, 0.0))[0] + v[0], groups.get(g, (0, 0.0))[1] + v[1])
    for name, v in last.items():
        if name.startswith("refine "):
            field = {"0": "refine keys", "1": "refine values", "2": "refine times"}.get(name.split()[1].split(".")[0], "refine other")
            add(field, v)
        else: add(name, v)
    total = sum(v[1] for v in groups.values())
    print(f"== {path}: total {total:.1f} ms")
    for g, (n, ms) in groups.items(): print(f"  {g:18} {ms:9.1f} ms  ({n} marks)")
